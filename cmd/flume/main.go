// flume asks Flume's cloud API about an account's water monitors; the
// command is internal/cli.
package main

import (
	"context"
	"os"
	"time"

	"github.com/mycophonic/primordium/app"
	"github.com/mycophonic/primordium/app/shutdown"
	"go.farcloser.world/xhttp"

	"github.com/duncanite/go-flume/internal/cli"
)

// requestTimeout bounds one request to Flume's servers.
const requestTimeout = 30 * time.Second

func main() {
	app.Main(&app.Options{Name: "flume"}, func(ctx context.Context) error {
		// The strictest Flume's servers take: a hybrid key exchange, and
		// the keys a public authority issues.
		client := xhttp.NewClient(xhttp.Config{TLS: xhttp.AnyHybrid, Certificates: xhttp.AnyKeys})
		client.Timeout = requestTimeout

		if code := cli.Run(ctx, os.Args[1:], os.Stdout, os.Stderr, client, os.Getenv); code != cli.ExitOK {
			return shutdown.ExitError(code)
		}

		return nil
	})
}
