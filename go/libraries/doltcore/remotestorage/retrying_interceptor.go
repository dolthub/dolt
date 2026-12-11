// Copyright 2020 Dolthub, Inc.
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
	"errors"
	"fmt"

	"github.com/cenkalti/backoff/v4"
	"google.golang.org/grpc"
)

const (
	grpcRetries = 5
)

func grpcBackOff(ctx context.Context) backoff.BackOff {
	ret := backoff.NewExponentialBackOff()
	return backoff.WithContext(backoff.WithMaxRetries(ret, grpcRetries), ctx)
}

func RetryingUnaryClientInterceptor(ctx context.Context, method string, req, reply interface{}, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	var lastErr error
	doit := func() error {
		lastErr = invoker(ctx, method, req, reply, cc, opts...)
		return processGrpcErr(lastErr)
	}
	err := backoff.Retry(doit, grpcBackOff(ctx))
	return withLastAttemptErr(ctx, err, lastErr)
}

// withLastAttemptErr adds |lastErr| to the message of |err| when |err| is
// the context error which ended our retries, so that the error says why the
// attempts before the deadline failed. The result still wraps |err|.
func withLastAttemptErr(ctx context.Context, err, lastErr error) error {
	if err == nil || lastErr == nil || err == lastErr || ctx.Err() == nil || !errors.Is(err, ctx.Err()) {
		return err
	}
	return fmt.Errorf("%w; last attempt failed with: %v", err, lastErr)
}
