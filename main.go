package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"
)

type Config struct {
	ID              string `json:"id"`
	Listen          string `json:"listen"`
	Target          string `json:"target"` 
	ReadBufferBytes int    `json:"read_buffer_bytes"`
}

func loadConfig(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("读取配置文件失败: %w", err)
	}

	var cfg Config
	if err := json.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("解析 JSON 失败: %w", err)
	}

	if cfg.ID == "" {
		return nil, fmt.Errorf("配置缺少 id")
	}
	if cfg.Target == "" {
		cfg.Target = cfg.Listen
	}
	if cfg.Target == "" {
		return nil, fmt.Errorf("配置缺少 target")
	}
	return &cfg, nil
}

func main() {
	configPath := flag.String("config", "config.json", "配置文件路径")
	flag.Parse()

	cfg, err := loadConfig(*configPath)
	if err != nil {
		log.Fatal(err)
	}

	remoteAddr, err := net.ResolveUDPAddr("udp", cfg.Target)
	if err != nil {
		log.Fatalf("解析 UDP 地址失败 (%s): %v", cfg.Target, err)
	}

	// 若需要绑定特定本地端口发送，可改用 net.DialUDP 或 ListenPacket
	conn, err := net.DialUDP("udp", nil, remoteAddr)
	if err != nil {
		log.Fatalf("创建 UDP 连接失败: %v", err)
	}
	defer conn.Close()

	if cfg.ReadBufferBytes > 0 {
		if err := conn.SetReadBuffer(cfg.ReadBufferBytes); err != nil {
			log.Printf("设置读缓冲区失败 (可能受系统 rmem_max 限制): %v", err)
		}
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	log.Printf("UDP 发送服务启动: id=%s target=%s read_buffer_bytes=%d interval=2s",
		cfg.ID, remoteAddr.String(), cfg.ReadBufferBytes)

	var seq atomic.Uint64
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	sendOnce := func() {
		n := seq.Add(1)
		now := time.Now().Format("2006-01-02 15:04:05.000")
		payload := fmt.Sprintf("%s|%d|%s", cfg.ID, n, now)

		if _, err := conn.Write([]byte(payload)); err != nil {
			log.Printf("发送失败 (seq=%d): %v", n, err)
			return
		}
		log.Printf("已发送: %s", payload)
	}

	// 启动后立即发第一条，随后每 2 秒一条
	sendOnce()

	for {
		select {
		case <-ctx.Done():
			log.Println("收到退出信号，UDP 发送服务停止")
			return
		case <-ticker.C:
			sendOnce()
		}
	}
}

