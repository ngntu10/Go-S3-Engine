package grpcnode

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ngntu10/Go-S3-Engine/internal/blob"
)

const (
	errTagIncompleteBody = "incomplete_body:"
	errTagEntityTooLarge = "entity_too_large:"
	errTagBadDigest      = "bad_digest:"
	errTagSHA256Mismatch = "sha256_mismatch:"
	errTagInvalidBlobID  = "invalid_blob_id:"
)

// ToGRPCError maps internal blob errors to canonical gRPC status codes so the Gateway
// can distinguish transport failures, missing replicas, disk full, and client digest errors.
func ToGRPCError(err error) error {
	if err == nil {
		return nil
	}
	if _, ok := status.FromError(err); ok {
		return err
	}

	switch {
	case errors.Is(err, blob.ErrNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, blob.ErrInsufficientSpace):
		return status.Error(codes.ResourceExhausted, err.Error())
	case errors.Is(err, blob.ErrIncompleteBody):
		return status.Error(codes.InvalidArgument, errTagIncompleteBody+err.Error())
	case errors.Is(err, blob.ErrEntityTooLarge):
		return status.Error(codes.InvalidArgument, errTagEntityTooLarge+err.Error())
	case errors.Is(err, blob.ErrBadDigest):
		return status.Error(codes.InvalidArgument, errTagBadDigest+err.Error())
	case errors.Is(err, blob.ErrContentSHA256Mismatch):
		return status.Error(codes.InvalidArgument, errTagSHA256Mismatch+err.Error())
	case errors.Is(err, blob.ErrInvalidBlobID):
		return status.Error(codes.InvalidArgument, errTagInvalidBlobID+err.Error())
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, err.Error())
	case errors.Is(err, context.DeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, err.Error())
	default:
		return status.Error(codes.Internal, err.Error())
	}
}

// FromGRPCError reconstructs typed blob.Err* sentinel errors from gRPC status responses.
func FromGRPCError(err error) error {
	if err == nil {
		return nil
	}
	st, ok := status.FromError(err)
	if !ok {
		return err
	}

	msg := st.Message()
	switch st.Code() {
	case codes.NotFound:
		return fmt.Errorf("%w: %s", blob.ErrNotFound, msg)
	case codes.ResourceExhausted:
		return fmt.Errorf("%w: %s", blob.ErrInsufficientSpace, msg)
	case codes.InvalidArgument:
		switch {
		case strings.HasPrefix(msg, errTagIncompleteBody):
			return fmt.Errorf("%w: %s", blob.ErrIncompleteBody, strings.TrimPrefix(msg, errTagIncompleteBody))
		case strings.HasPrefix(msg, errTagEntityTooLarge):
			return fmt.Errorf("%w: %s", blob.ErrEntityTooLarge, strings.TrimPrefix(msg, errTagEntityTooLarge))
		case strings.HasPrefix(msg, errTagBadDigest):
			return fmt.Errorf("%w: %s", blob.ErrBadDigest, strings.TrimPrefix(msg, errTagBadDigest))
		case strings.HasPrefix(msg, errTagSHA256Mismatch):
			return fmt.Errorf("%w: %s", blob.ErrContentSHA256Mismatch, strings.TrimPrefix(msg, errTagSHA256Mismatch))
		case strings.HasPrefix(msg, errTagInvalidBlobID):
			return fmt.Errorf("%w: %s", blob.ErrInvalidBlobID, strings.TrimPrefix(msg, errTagInvalidBlobID))
		}
	case codes.Canceled:
		return context.Canceled
	case codes.DeadlineExceeded:
		return context.DeadlineExceeded
	}
	return err
}

// IsUnavailable reports whether err indicates a node/network transport failure (retryable on another replica).
func IsUnavailable(err error) bool {
	if err == nil {
		return false
	}
	st, ok := status.FromError(err)
	if !ok {
		return false
	}
	return st.Code() == codes.Unavailable || st.Code() == codes.DeadlineExceeded
}
