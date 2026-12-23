// Command client calls users.v1.UserService over an existing connection.
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"

	"github.com/nats-io/nats.go"

	usersv1 "github.com/reisei231/protonats/examples/quickstart/gen/users/v1"
	"github.com/reisei231/protonats/rpc"
	"github.com/reisei231/protonats/status"
)

func run(ctx context.Context, id string) error {
	nc, err := nats.Connect(nats.DefaultURL)
	if err != nil {
		return err
	}
	defer nc.Close() // the client does not own the connection

	user, err := usersv1.NewUserServiceNATSClient(rpc.NewClient(nc)).GetUser(ctx, &usersv1.GetUserRequest{Id: id})
	switch {
	case errors.Is(err, status.ErrNotFound):
		fmt.Println("no such user")
		return nil
	case err != nil:
		return err
	}
	fmt.Println(user.Name)
	return nil
}

func main() {
	id := "42"
	if len(os.Args) > 1 {
		id = os.Args[1]
	}
	if err := run(context.Background(), id); err != nil {
		log.Fatal(err)
	}
}
