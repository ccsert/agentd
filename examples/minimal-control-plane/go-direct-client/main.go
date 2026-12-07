// The Go counterpart to the TypeScript and Java direct clients.
package main

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"strings"
	"time"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"connectrpc.com/connect"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(args []string) error {
	if len(args) != 1 {
		return fmt.Errorf("usage: status | probe")
	}
	addr := os.Getenv("AGENTD_ADDR")
	if addr == "" {
		addr = "127.0.0.1:17420"
	}
	if !strings.Contains(addr, "://") {
		addr = "http://" + addr
	}
	client := agentdv1connect.NewDaemonServiceClient(http.DefaultClient, addr)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	switch args[0] {
	case "status":
		resp, err := client.GetStatus(ctx, connect.NewRequest(&pb.GetStatusRequest{}))
		if err != nil {
			return err
		}
		return printJSON(resp.Msg)
	case "probe":
		resp, err := client.ProbeRuntimes(ctx, connect.NewRequest(&pb.ProbeRuntimesRequest{Level: pb.ProbeLevel_PROBE_LEVEL_LOCAL}))
		if err != nil {
			return err
		}
		return printJSON(resp.Msg)
	default:
		return fmt.Errorf("usage: status | probe")
	}
}

func printJSON(msg proto.Message) error {
	data, err := protojson.Marshal(msg)
	if err == nil {
		_, err = fmt.Println(string(data))
	}
	return err
}
