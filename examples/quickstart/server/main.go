// Command server serves users.v1.UserService.
package main

import (
	"context"
	"log"
	"os/signal"
	"syscall"

	"github.com/nats-io/nats.go"

	"github.com/reisei231/protonats"
	usersv1 "github.com/reisei231/protonats/examples/quickstart/gen/users/v1"
	"github.com/reisei231/protonats/status"
)

type users struct{ byID map[string]*usersv1.User }

func (u users) GetUser(_ context.Context, req *usersv1.GetUserRequest) (*usersv1.User, error) {
	user, ok := u.byID[req.Id]
	if !ok {
		return nil, status.Errorf(status.NotFound, "user %q does not exist", req.Id)
	}
	return user, nil
}

func run(ctx context.Context) error {
	app, err := protonats.New(protonats.WithURL(nats.DefaultURL), protonats.WithEnv())
	if err != nil {
		return err
	}
	usersv1.RegisterUserServiceNATSServer(app, users{map[string]*usersv1.User{
		"42": {Id: "42", Name: "Ada"},
	}})
	return app.Run(ctx)
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := run(ctx); err != nil {
		log.Fatal(err)
	}
}
