package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"io/ioutil"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"
)

// 配置结构
type Config struct {
	Targets []Target `json:"targets"`
}

// 目标结构
type Target struct {
	Name       string `json:"name"`
	Address    string `json:"address"`
	Protocol   string `json:"protocol"`
	Expected   string `json:"expected"`
	RetryCount int    `json:"retry_count,omitempty"`
}

// 探测结果结构
type Result struct {
	Target       Target
	Success      bool
	ResponseTime time.Duration
	Error        string
}

// 探测接口
type Prober interface {
	Probe(target Target) Result
}

// HTTP探测器
type HTTPProber struct{}

func (p *HTTPProber) Probe(target Target) Result {
	var result Result
	result.Target = target

	// 创建HTTP客户端，设置超时
	client := &http.Client{
		Timeout: time.Duration(timeout) * time.Second,
	}

	// 记录开始时间
	start := time.Now()

	// 发送HTTP请求
	resp, err := client.Get(target.Address)

	// 计算响应时间
	result.ResponseTime = time.Since(start)

	if err != nil {
		result.Success = false
		result.Error = err.Error()
		return result
	}
	defer resp.Body.Close()

	// 检查响应状态码
	statusCode := resp.Status
	if strings.Contains(target.Expected, "200 OK") {
		result.Success = strings.Contains(statusCode, "200 OK")
	} else if strings.Contains(target.Expected, "Contains") {
		// 检查响应体是否包含指定内容（优化：只读取前10KB）
		expectedContent := strings.Trim(target.Expected, "Contains \"")
		expectedContent = strings.Trim(expectedContent, "\"")

		// 只读取前10KB
		body := make([]byte, 10*1024)
		n, err := resp.Body.Read(body)
		if err != nil && err != io.EOF {
			result.Success = false
			result.Error = "无法读取响应体"
			return result
		}

		result.Success = strings.Contains(string(body[:n]), expectedContent)
	} else {
		result.Success = true
	}

	if !result.Success {
		result.Error = fmt.Sprintf("期望: %s, 实际: %s", target.Expected, statusCode)
	}

	return result
}

// TCP探测器
type TCPProber struct{}

func (p *TCPProber) Probe(target Target) Result {
	var result Result
	result.Target = target

	// 记录开始时间
	start := time.Now()

	// 建立TCP连接
	conn, err := net.DialTimeout("tcp", target.Address, time.Duration(timeout)*time.Second)

	// 计算响应时间
	result.ResponseTime = time.Since(start)

	if err != nil {
		result.Success = false
		result.Error = err.Error()
		return result
	}
	defer conn.Close()

	result.Success = true
	return result
}

// 默认探测器
type DefaultProber struct{}

func (p *DefaultProber) Probe(target Target) Result {
	var result Result
	result.Target = target
	result.Success = false
	result.Error = "不支持的协议"
	return result
}

// 探测器工厂
func NewProber(protocol string) Prober {
	switch strings.ToLower(protocol) {
	case "http":
		return &HTTPProber{}
	case "tcp":
		return &TCPProber{}
	default:
		return &DefaultProber{}
	}
}

// 命令行参数
var (
	configPath string
	timeout    int
	verbose    bool
)

func init() {
	flag.StringVar(&configPath, "config", "config.json", "指定配置文件的路径")
	flag.IntVar(&timeout, "timeout", 3, "单次探测超时时间（单位：秒）")
	flag.BoolVar(&verbose, "v", false, "开启详细模式，实时打印每一个目标的探测状态")

	// 添加帮助信息
	flag.Usage = func() {
		fmt.Println("服务健康探测器")
		fmt.Println("用法: monitor [选项]")
		fmt.Println("选项:")
		flag.PrintDefaults()
	}
}

func main() {
	// 解析命令行参数
	flag.Parse()

	// 读取配置文件
	config, err := readConfig(configPath)
	if err != nil {
		fmt.Printf("错误：无法读取配置文件 %s: %v\n", configPath, err)
		os.Exit(1)
	}

	// 验证配置
	if err := validateConfig(config); err != nil {
		fmt.Printf("错误：配置文件验证失败: %v\n", err)
		os.Exit(1)
	}

	// 并发探测所有目标
	results := probeTargets(config.Targets)

	// 生成报告
	report := generateReport(results)

	// 打印报告
	printReport(report)

	// 保存报告到文件
	saveReport(report)
}

// 读取配置文件
func readConfig(path string) (Config, error) {
	var config Config
	content, err := ioutil.ReadFile(path)
	if err != nil {
		return config, err
	}

	err = json.Unmarshal(content, &config)
	return config, err
}

// 验证配置
func validateConfig(config Config) error {
	if len(config.Targets) == 0 {
		return fmt.Errorf("配置文件中没有目标")
	}

	for i, target := range config.Targets {
		if target.Name == "" {
			return fmt.Errorf("第%d个目标的名称不能为空", i+1)
		}
		if target.Address == "" {
			return fmt.Errorf("第%d个目标的地址不能为空", i+1)
		}
		if target.Protocol == "" {
			return fmt.Errorf("第%d个目标的协议不能为空", i+1)
		}
		if target.RetryCount > 3 {
			return fmt.Errorf("第%d个目标的重试次数不能超过3", i+1)
		}
	}

	return nil
}

// 并发探测所有目标
func probeTargets(targets []Target) []Result {
	var wg sync.WaitGroup
	resultChan := make(chan Result, len(targets))
	// 添加并发限制
	semaphore := make(chan struct{}, 10) // 最多同时执行10个探测任务

	for _, target := range targets {
		wg.Add(1)
		go func(t Target) {
			defer wg.Done()
			semaphore <- struct{}{}        // 获取信号量
			defer func() { <-semaphore }() // 释放信号量
			result := probeTarget(t)
			resultChan <- result
		}(target)
	}

	// 等待所有探测完成
	go func() {
		wg.Wait()
		close(resultChan)
	}()

	// 收集结果
	var results []Result
	for result := range resultChan {
		results = append(results, result)
	}

	return results
}

// 探测单个目标
func probeTarget(target Target) Result {
	var result Result
	result.Target = target

	// 模拟探测任务的执行时间
	time.Sleep(1 * time.Second)

	// 使用探测器接口
	prober := NewProber(target.Protocol)
	result = prober.Probe(target)

	// 重试机制
	retryCount := target.RetryCount
	for i := 0; i < retryCount && !result.Success; i++ {
		if verbose {
			fmt.Printf("%s 探测失败，正在重试 (%d/%d)...\n", target.Name, i+1, retryCount)
		}
		time.Sleep(500 * time.Millisecond)
		result = prober.Probe(target)
	}

	if verbose {
		if result.Success {
			fmt.Printf("%s 探测成功，响应时间：%v\n", target.Name, result.ResponseTime)
		} else {
			fmt.Printf("%s 探测失败：%s\n", target.Name, result.Error)
		}
	}

	return result
}

// 探测HTTP目标（旧方法，保留用于兼容性）
func probeHTTP(target Target) Result {
	prober := &HTTPProber{}
	return prober.Probe(target)
}

// 探测TCP目标（旧方法，保留用于兼容性）
func probeTCP(target Target) Result {
	prober := &TCPProber{}
	return prober.Probe(target)
}

// 生成报告
func generateReport(results []Result) map[string]interface{} {
	total := len(results)
	successCount := 0
	var totalResponseTime time.Duration
	var responseTimes []time.Duration
	var worstTarget Target
	var worstResponseTime time.Duration

	for _, result := range results {
		if result.Success {
			successCount++
		}
		totalResponseTime += result.ResponseTime
		responseTimes = append(responseTimes, result.ResponseTime)

		// 找出响应最慢的服务
		if result.ResponseTime > worstResponseTime {
			worstResponseTime = result.ResponseTime
			worstTarget = result.Target
		}
	}

	successRate := float64(successCount) / float64(total) * 100
	averageResponseTime := totalResponseTime / time.Duration(total)

	report := map[string]interface{}{
		"total_targets":         total,
		"success_count":         successCount,
		"failure_count":         total - successCount,
		"success_rate":          fmt.Sprintf("%.2f%%", successRate),
		"average_response_time": averageResponseTime,
		"worst_target":          worstTarget.Name,
		"worst_response_time":   worstResponseTime,
		"results":               results,
		"timestamp":             time.Now(),
	}

	return report
}

// 打印报告
func printReport(report map[string]interface{}) {
	fmt.Println("=== 服务健康探测报告 ===")
	fmt.Printf("总目标数: %d\n", report["total_targets"])
	fmt.Printf("成功数: %d\n", report["success_count"])
	fmt.Printf("失败数: %d\n", report["failure_count"])
	fmt.Printf("成功率: %s\n", report["success_rate"])
	fmt.Printf("平均响应时间: %v\n", report["average_response_time"])
	worstResponseTime := report["worst_response_time"].(time.Duration)
	fmt.Printf("响应最慢的服务: %s (%.2f 秒)\n", report["worst_target"], worstResponseTime.Seconds())

	fmt.Println("\n=== 详细结果 ===")
	results := report["results"].([]Result)
	for _, result := range results {
		status := "成功"
		if !result.Success {
			status = "失败"
		}
		fmt.Printf("%s: %s, 响应时间: %v", result.Target.Name, status, result.ResponseTime)
		if !result.Success {
			fmt.Printf(" (错误: %s)", result.Error)
		}
		fmt.Println()
	}
}

// 保存报告到文件
func saveReport(report map[string]interface{}) {
	timestamp := time.Now().Format("20060102150405")
	filename := fmt.Sprintf("monitor-log-%s.log", timestamp)

	// 生成报告内容
	var reportContent strings.Builder
	reportContent.WriteString("=== 服务健康探测报告 ===\n")
	reportContent.WriteString(fmt.Sprintf("生成时间: %s\n", report["timestamp"].(time.Time).Format("2006-01-02 15:04:05")))
	reportContent.WriteString(fmt.Sprintf("总目标数: %d\n", report["total_targets"]))
	reportContent.WriteString(fmt.Sprintf("成功数: %d\n", report["success_count"]))
	reportContent.WriteString(fmt.Sprintf("失败数: %d\n", report["failure_count"]))
	reportContent.WriteString(fmt.Sprintf("成功率: %s\n", report["success_rate"]))
	reportContent.WriteString(fmt.Sprintf("平均响应时间: %v\n", report["average_response_time"]))
	worstResponseTime := report["worst_response_time"].(time.Duration)
	reportContent.WriteString(fmt.Sprintf("响应最慢的服务: %s (%.2f 秒)\n", report["worst_target"], worstResponseTime.Seconds()))

	reportContent.WriteString("\n=== 详细结果 ===\n")
	results := report["results"].([]Result)
	for _, result := range results {
		status := "成功"
		if !result.Success {
			status = "失败"
		}
		reportContent.WriteString(fmt.Sprintf("%s: %s, 响应时间: %v", result.Target.Name, status, result.ResponseTime))
		if !result.Success {
			reportContent.WriteString(fmt.Sprintf(" (错误: %s)", result.Error))
		}
		reportContent.WriteString("\n")
	}

	// 写入文件
	err := ioutil.WriteFile(filename, []byte(reportContent.String()), 0644)
	if err != nil {
		fmt.Printf("错误：无法保存报告到文件 %s: %v\n", filename, err)
		return
	}

	fmt.Printf("\n报告已保存到: %s\n", filename)
}
