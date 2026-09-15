package main

import (
	"testing"
	"time"
)

// 测试HTTP探测
func TestProbeHTTP(t *testing.T) {
	target := Target{
		Name:       "百度搜索",
		Address:    "https://www.baidu.com",
		Protocol:   "http",
		Expected:   "200 OK",
		RetryCount: 2,
	}

	result := probeHTTP(target)
	if !result.Success {
		t.Errorf("HTTP探测失败: %s", result.Error)
	}
}

// 测试TCP探测
func TestProbeTCP(t *testing.T) {
	// 测试一个可能不存在的TCP服务，预期失败
	target := Target{
		Name:       "测试TCP",
		Address:    "localhost:9999",
		Protocol:   "tcp",
		Expected:   "Connected",
		RetryCount: 1,
	}

	result := probeTCP(target)
	// 由于是测试环境，这个端口可能没有服务，所以预期失败
	// 这里主要测试函数是否正常执行，而不是测试具体服务是否可用
	if result.Success {
		t.Logf("TCP探测意外成功，可能端口 %s 上有服务运行", target.Address)
	}
}

// 测试配置读取
func TestReadConfig(t *testing.T) {
	config, err := readConfig("config.json")
	if err != nil {
		t.Errorf("读取配置文件失败: %v", err)
	}

	if len(config.Targets) == 0 {
		t.Errorf("配置文件中没有目标")
	}
}

// 测试报告生成
func TestGenerateReport(t *testing.T) {
	// 创建测试结果
	results := []Result{
		{
			Target: Target{
				Name:     "测试服务1",
				Address:  "https://www.baidu.com",
				Protocol: "http",
			},
			Success:      true,
			ResponseTime: 100 * time.Millisecond,
		},
		{
			Target: Target{
				Name:     "测试服务2",
				Address:  "https://www.google.com",
				Protocol: "http",
			},
			Success:      false,
			ResponseTime: 200 * time.Millisecond,
			Error:        "连接超时",
		},
	}

	report := generateReport(results)
	if report["total_targets"] != 2 {
		t.Errorf("总目标数计算错误")
	}

	if report["success_count"] != 1 {
		t.Errorf("成功数计算错误")
	}

	if report["failure_count"] != 1 {
		t.Errorf("失败数计算错误")
	}
}
