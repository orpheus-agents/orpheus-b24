package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/orpheus-agents/orpheus-b24/internal/bitrix24"
	"github.com/orpheus-agents/orpheus-b24/internal/config"
	"github.com/orpheus-agents/orpheus-b24/internal/connector"
	"github.com/orpheus-agents/orpheus-b24/internal/localize"
	"github.com/orpheus-agents/orpheus-b24/internal/orpheus"
	"github.com/orpheus-agents/orpheus-b24/internal/sandbox"
	"github.com/orpheus-agents/orpheus-b24/migrations"
	"golang.org/x/sync/errgroup"
)

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stderr, nil)))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx, os.Args[1:])
	interrupted := ctx.Err() != nil
	stop()
	if err != nil && !interrupted {
		slog.Error("connector stopped", "reason", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	if len(args) == 2 && args[0] == "migrate" && (args[1] == "up" || args[1] == "down") {
		db, err := open(ctx)
		if err != nil {
			return err
		}
		defer db.Close()
		err = migrations.Run(ctx, db, args[1])
		if err != nil {
			return errors.New("migration failed")
		}
		return nil
	}
	if len(args) != 1 {
		return errors.New("expected check, validate, migrate up, migrate down, serve or healthcheck")
	}
	addr := os.Getenv("LISTEN_ADDR")
	if addr == "" {
		addr = "127.0.0.1:8080"
	}
	action := args[0]
	if action == "healthcheck" {
		cl := http.Client{Timeout: 3 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
		host, port, err := net.SplitHostPort(addr)
		if err != nil {
			return err
		}
		switch host {
		case "", "0.0.0.0":
			host = "127.0.0.1"
		case "::":
			host = "::1"
		}
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+net.JoinHostPort(host, port)+"/readyz", nil)
		if err != nil {
			return err
		}
		res, err := cl.Do(request)
		if err != nil {
			return err
		}
		defer func() { _ = res.Body.Close() }()
		if res.StatusCode != 200 {
			return errors.New("not ready")
		}
		return nil
	}
	if action != "validate" && action != "serve" && action != "check" {
		return errors.New("unknown command")
	}
	dir := os.Getenv("WORKFLOWS_DIR")
	if dir == "" {
		dir = "workflows"
	}
	groups, err := config.LoadAll(dir)
	if err != nil {
		return err
	}
	days, err := retentionDays(os.Getenv("B24_RETENTION_DAYS"))
	if err != nil {
		return err
	}
	messages, err := localize.Load()
	if err != nil {
		return err
	}
	apiKey := os.Getenv("ORPHEUS_API_KEY")
	if action == "check" {
		if apiKey == "" {
			return nil
		}
		return orpheus.ValidateAPIKey(apiKey)
	}
	core, err := orpheus.New(os.Getenv("ORPHEUS_BASE_URL"), apiKey)
	if err != nil {
		return err
	}
	box, err := sandbox.Open()
	if err != nil {
		return err
	}
	portals := bitrix24.Portals{}
	build := func(groups []*config.Routes, db *pgxpool.Pool) ([]*connector.Connector, error) {
		var bots []*connector.Connector
		seen := map[string]bool{}
		for _, routes := range groups {
			b := routes.Bot
			bot, err := portals.New(os.Getenv(b.WebhookEnv), os.Getenv(b.TokenEnv), b.ID)
			if err != nil {
				return nil, err
			}
			bot.BotType = b.Type
			source := bot.Source()
			if seen[source] {
				return nil, errors.New("conflicting bot settings for the same portal and bot ID")
			}
			seen[source] = true
			instance := connector.New(db, core, bot, routes, messages)
			instance.RetentionDays = days
			instance.Box = box
			bots = append(bots, instance)
		}
		return bots, nil
	}
	if action == "validate" {
		bots, err := build(groups, nil)
		if err != nil {
			return err
		}
		return validate(ctx, bots)
	}
	db, err := open(ctx)
	if err != nil {
		return err
	}
	defer db.Close()
	instances, err := build(groups, db)
	if err != nil {
		return err
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	var handler atomic.Value
	publish := func(bots []*connector.Connector) { handler.Store(connector.SystemHandler(bots)) }
	publish(instances)
	srv := http.Server{
		Handler:           http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { handler.Load().(http.Handler).ServeHTTP(w, r) }),
		ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 20 * time.Second,
	}
	child, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			cancel()
		}
	}()
	defer func() { _ = srv.Close() }()
	reload := make(chan os.Signal, 1)
	signal.Notify(reload, syscall.SIGHUP)
	defer signal.Stop(reload)
	err = serve(child, instances, reload, func() ([]*connector.Connector, error) {
		next, err := config.LoadAll(dir)
		if err != nil {
			return nil, err
		}
		return build(next, db)
	}, publish)
	if be, ok := errors.AsType[*bitrix24.Error](err); ok {
		return be
	}
	if err == nil {
		return nil
	}
	return fmt.Errorf("check database, bot ownership and connectivity (%T)", err)
}

func open(ctx context.Context) (*pgxpool.Pool, error) {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		return nil, errors.New("DATABASE_URL is required")
	}
	db, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, errors.New("invalid DATABASE_URL")
	}
	if db.Config().MaxConns < 2 {
		db.Close()
		return nil, errors.New("at least two database connections required")
	}
	return db, nil
}

func retentionDays(raw string) (int, error) {
	if raw == "" {
		return connector.DefaultRetentionDays, nil
	}
	days, err := strconv.Atoi(raw)
	if err != nil || days < 0 || days > 36500 {
		return 0, errors.New("B24_RETENTION_DAYS must be between 0 and 36500")
	}
	return days, nil
}

func validate(ctx context.Context, bots []*connector.Connector) error {
	for _, bot := range bots {
		if _, err := bot.Core.CheckWorkflows(ctx, bot.Routes); err != nil {
			return err
		}
		if err := bot.Bot.Validate(ctx); err != nil {
			return err
		}
	}
	return nil
}

// Validate the replacement and reserve new bots before stopping any pollers.
func serve(ctx context.Context, bots []*connector.Connector, reload <-chan os.Signal, load func() ([]*connector.Connector, error), publish func([]*connector.Connector)) error {
	locks := connector.Ownership{}
	defer locks.Close()
	if err := locks.Reserve(ctx, bots); err != nil {
		return err
	}
	start := (*connector.Connector).Run
	for {
		parent, stop := context.WithCancel(ctx)
		group, running := errgroup.WithContext(parent)
		for _, bot := range bots {
			group.Go(func() error { return start(bot, running) })
		}
		var next []*connector.Connector
		for next == nil && running.Err() == nil {
			select {
			case <-running.Done():
			case <-reload:
				candidate, err := load()
				if err == nil {
					validation, cancel := context.WithTimeout(running, time.Minute)
					err = validate(validation, candidate)
					if err == nil {
						err = locks.Reserve(validation, candidate)
					}
					cancel()
				}
				if err != nil {
					slog.Warn("workflow reload rejected", "reason", err)
					continue
				}
				next = candidate
			}
		}
		stop()
		if err := group.Wait(); next == nil || !errors.Is(err, context.Canceled) {
			return err
		}
		bots = next
		// The replacement passed preflight while the old pollers were live.
		start = (*connector.Connector).RunValidated
		locks.Retain(bots)
		publish(bots)
		slog.Info("reloaded workflows", "bots", len(bots))
	}
}
