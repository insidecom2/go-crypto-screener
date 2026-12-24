package main

import (
	"context"
	"crypto-screener/configs"
	"crypto-screener/internal/adaptors"
	"crypto-screener/internal/healthy"
	"crypto-screener/internal/screener"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/joho/godotenv"
	"github.com/labstack/echo/v4"
	"github.com/labstack/echo/v4/middleware"
)

func main() {
	slogConfig()

	if err := godotenv.Load(); err != nil {
		slog.Info(".env not loaded")
	}

	config := configs.Config{
		ApiKey: getEnv("CMC_API_KEY", ""),
		Port:   getEnv("PORT", "8080"),
	}

	client := &http.Client{Timeout: 30 * time.Second}
	screenerSvc := screener.NewService(
		adaptors.NewCmc(&config, client),
		adaptors.NewBinance(client),
	)
	cache := screener.NewCache()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go screener.StartWorker(ctx, screenerSvc, cache)

	e := echo.New()
	e.HideBanner = true
	e.Use(middleware.Logger())
	e.Use(middleware.Recover())
	e.Use(middleware.CORS())
	g := e.Group("/api/v1")

	healthy.Register(g)
	screener.Register(g, cache)

	slog.Info("Server start with", "port", config.Port)

	go func() {
		if err := e.Start(fmt.Sprintf(":%s", config.Port)); err != nil && err != http.ErrServerClosed {
			slog.Error("server stopped", "err", err)
			stop()
		}
	}()

	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := e.Shutdown(shutdownCtx); err != nil {
		slog.Error("server shutdown failed", "err", err)
	}
}

func slogConfig() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))
	slog.SetDefault(logger)
}

func getEnv(key, defaultVal string) string {
	value, ok := os.LookupEnv(key)
	if !ok {
		return defaultVal
	}

	return value
}
