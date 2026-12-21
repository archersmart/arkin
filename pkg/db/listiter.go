package db

import (
	"context"
	"fmt"
	"iter"
	"strconv"
	"strings"

	"k8s.io/apimachinery/pkg/selection"
	"k8s.io/apiserver/pkg/storage"
)

const (
	minAdaptiveChunk int64 = 32
	maxAdaptiveChunk int64 = 1000
)

func nextChunkLimit(current, requested int64) int64 {
	next := current * 2
	if next < minAdaptiveChunk {
		next = minAdaptiveChunk
	}
	maxChunk := maxAdaptiveChunk
	if requested > maxChunk {
		maxChunk = requested
	}
	if next > maxChunk {
		next = maxChunk
	}
	return next
}

func parseContinueToken(token string) (rev, after int64, err error) {
	contRev, contAfter, ok := strings.Cut(token, ":")
	if !ok || contRev == "" || contAfter == "" {
		return 0, 0, fmt.Errorf("invalid continue token %q", token)
	}
	rev, err = strconv.ParseInt(contRev, 10, 64)
	if err != nil {
		return 0, 0, fmt.Errorf("invalid continue token %q, failed to parse revision: %w", token, err)
	}
	after, err = strconv.ParseInt(contAfter, 10, 64)
	if err != nil {
		return 0, 0, fmt.Errorf("invalid continue token %q, failed to parse: %w", token, err)
	}
	return rev, after, nil
}

func newLister(ctx context.Context, db *db, namespace string, opts storage.ListOptions, after bool) (string, iter.Seq2[record, error], error) {
	var (
		rev, cont int64
		err       error
	)

	if opts.ResourceVersion != "" {
		rev, err = strconv.ParseInt(opts.ResourceVersion, 10, 64)
		if err != nil {
			return "", nil, fmt.Errorf("invalid resource version %q, failed to parse: %w", opts.ResourceVersion, err)
		}
	}

	if opts.Predicate.Continue != "" {
		rev, cont, err = parseContinueToken(opts.Predicate.Continue)
		if err != nil {
			return "", nil, err
		}
	}

	chunkLimit := opts.Predicate.Limit
	listMeta, records, err := db.list(ctx, getNamespace(namespace), getName(opts), rev, after, cont, chunkLimit, opts.Predicate.Field)
	if err != nil {
		return "", nil, err
	}

	rev = listMeta.ListID

	return strconv.FormatInt(listMeta.ListID, 10), func(yield func(record, error) bool) {
		for {
			for _, record := range records {
				if !yield(record, nil) {
					return
				}
			}

			if opts.Predicate.Limit == 0 {
				// no limits mean we would have fetched all records initially
				return
			}

			if len(records) <= int(chunkLimit) {
				// When we fetch we always get one more record than the chunk limit. So if we have more records than
				// the chunk limit we know there could be more records to fetch. If <= chunkLimit we reached the end.
				return
			}

			// Grow chunk size exponentially when predicate filtering exhausts a chunk
			// so selective LabelSelectors with small Limit do not cause N+1 tiny queries.
			chunkLimit = nextChunkLimit(chunkLimit, opts.Predicate.Limit)

			// Continue to paginate records
			_, records, err = db.list(ctx, getNamespace(namespace), getName(opts), rev, false, records[len(records)-1].id, chunkLimit, opts.Predicate.Field)
			if err != nil {
				yield(record{}, err)
				return
			}
		}
	}, nil
}

func getNamespace(namespace string) *string {
	if namespace == "" {
		return nil
	}
	return &namespace
}

func getName(opts storage.ListOptions) *string {
	if opts.Predicate.Field == nil {
		return nil
	}

	for _, req := range opts.Predicate.Field.Requirements() {
		if req.Field == "metadata.name" && (req.Operator == selection.Equals || req.Operator == selection.DoubleEquals) && req.Value != "" {
			return &req.Value
		}
	}

	return nil
}
