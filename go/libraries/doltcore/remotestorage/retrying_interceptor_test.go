// Copyright 2026 Dolthub, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package remotestorage

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestRetryingUnaryClientInterceptorDeadlineReportsLastAttempt(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	unavailable := status.Error(codes.Unavailable, "connection refused")
	err := RetryingUnaryClientInterceptor(ctx, "/test/Method", nil, nil, nil, func(context.Context, string, interface{}, interface{}, *grpc.ClientConn, ...grpc.CallOption) error {
		return unavailable
	})
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Contains(t, err.Error(), "connection refused")
	// The error still has no gRPC status of its own, as before.
	require.Equal(t, codes.Unknown, status.Code(err))
}

func TestRetryingUnaryClientInterceptorReturnsPermanentError(t *testing.T) {
	notFound := status.Error(codes.NotFound, "no such repo")
	err := RetryingUnaryClientInterceptor(context.Background(), "/test/Method", nil, nil, nil, func(context.Context, string, interface{}, interface{}, *grpc.ClientConn, ...grpc.CallOption) error {
		return notFound
	})
	require.Equal(t, notFound, err)
}
