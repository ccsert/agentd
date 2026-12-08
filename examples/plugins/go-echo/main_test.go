// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"os"
	"testing"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

type echoRecordStream struct {
	pb.DriverPluginService_StreamPluginRecordsServer
	ctx  context.Context
	text []string
}

func (s *echoRecordStream) Context() context.Context { return s.ctx }

func (s *echoRecordStream) Send(resp *pb.StreamPluginRecordsResponse) error {
	if event := resp.GetRecord().GetSemanticEvent(); event != nil {
		s.text = append(s.text, event.GetText())
	}
	return nil
}

func TestGreetingOption(t *testing.T) {
	server := &echoServer{}
	manifest, err := server.GetPluginManifest(t.Context(), &pb.GetPluginManifestRequest{})
	schemas := manifest.GetOptionSchemas()
	if err != nil || len(schemas) != 2 {
		t.Fatalf("manifest: %v, %v", manifest, err)
	}
	prefix, secret := schemas[0], schemas[1]
	if prefix.GetKey() != "greeting_prefix" || prefix.GetType() != pb.PluginOptionType_PLUGIN_OPTION_TYPE_STRING ||
		prefix.GetDefaultValue() != "echo:" || prefix.GetRequired() || prefix.GetSecret() ||
		secret.GetKey() != "api_secret" || secret.GetType() != pb.PluginOptionType_PLUGIN_OPTION_TYPE_STRING ||
		secret.GetDescription() != "Optional upstream API secret" || secret.GetRequired() || !secret.GetSecret() {
		t.Fatalf("option schemas: %v", schemas)
	}
	const env = "AGENTD_PLUGIN_OPT_GREETING_PREFIX"
	for _, tc := range []struct {
		name, prefix, want string
		configured         bool
	}{
		{"default", "", "echo:payload", false},
		{"custom", "hi: ", "hi: payload", true},
		{"empty", "", "payload", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(env, tc.prefix)
			if !tc.configured {
				if err := os.Unsetenv(env); err != nil {
					t.Fatal(err)
				}
			}
			t.Setenv("AGENTD_PLUGIN_OPT_API_SECRET", "example-secret")
			start, err := server.OpenPluginSession(t.Context(), &pb.OpenPluginSessionRequest{Spec: &pb.RunSpec{
				RuntimeId: runtimeID, Prompt: "payload",
			}})
			if err != nil {
				t.Fatal(err)
			}
			id := start.GetPluginSessionId()
			defer server.ClosePluginSession(t.Context(), &pb.ClosePluginSessionRequest{PluginSessionId: id})
			_, err = server.DeliverPluginInput(t.Context(), &pb.DeliverPluginInputRequest{
				PluginSessionId: id, Input: &pb.DeliverInputCommand{
					InputId: "finish", Content: "/finish", Mode: pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE,
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			stream := &echoRecordStream{ctx: t.Context()}
			if err := server.StreamPluginRecords(&pb.StreamPluginRecordsRequest{PluginSessionId: id}, stream); err != nil {
				t.Fatal(err)
			}
			if len(stream.text) != 1 || stream.text[0] != tc.want {
				t.Fatalf("echo text = %q, want %q", stream.text, tc.want)
			}
		})
	}
}
