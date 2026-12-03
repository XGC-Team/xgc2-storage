package client

import (
	"encoding/json"
	"math/big"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/XGC-Team/xgc2-storage/api"
)

const maxHeaderTupleBytes = 4096

func validCanonicalKey(v string) bool {
	return v != "" && len(v) <= 512 && utf8.ValidString(v) && !strings.ContainsAny(v, "\x00\r\n")
}

func validPositiveVersion(v string) bool {
	n, err := strconv.ParseInt(v, 10, 64)
	return err == nil && n > 0 && strconv.FormatInt(n, 10) == v
}

func validHeaderTuple(raw json.RawMessage) bool {
	if len(raw) == 0 || len(raw) > maxHeaderTupleBytes {
		return false
	}
	var tuple []json.RawMessage
	if json.Unmarshal(raw, &tuple) != nil || len(tuple) == 0 {
		return false
	}
	canonical := make([]any, len(tuple))
	for i, elem := range tuple {
		var scalar any
		if json.Unmarshal(elem, &scalar) != nil {
			return false
		}
		canonical[i] = scalar
		switch v := scalar.(type) {
		case nil, bool, string:
		case map[string]any:
			number, ok := v["number"].(string)
			if !ok || len(v) != 1 || len(number) > 512 {
				return false
			}
			r, ok := new(big.Rat).SetString(number)
			if !ok || r.RatString() != number {
				return false
			}
		default:
			return false
		}
	}
	encoded, err := json.Marshal(canonical)
	return err == nil && string(encoded) == string(raw)
}

// A projection is an explicit wire contract. A peer must never silently return
// full Data when it did not understand a header query (or the reverse).
func validateSnapshotRepresentation(request api.SnapshotRequest, response api.SnapshotResponse) error {
	if len(request.Queries) != len(response.Results) {
		return &api.Error{Code: "data_loss", Message: "snapshot result count differs from its query plan"}
	}
	for i, query := range request.Queries {
		page := response.Results[i]
		if page.Collection != query.Collection {
			return &api.Error{Code: "data_loss", Message: "snapshot result collection differs from its query plan"}
		}
		if query.HeaderIndex != "" {
			if len(query.Keys) > 0 {
				if len(page.Records) != len(query.Keys) {
					return &api.Error{Code: "data_loss", Message: "snapshot header result omits an exact key"}
				}
			} else {
				if query.Index == "" {
					return &api.Error{Code: "data_loss", Message: "snapshot paged header query requires a scalar index"}
				}
				limit := query.Limit
				if limit == 0 {
					limit = 200
				}
				if len(page.Records) > limit {
					return &api.Error{Code: "data_loss", Message: "snapshot paged header result exceeds page limit"}
				}
				if page.NextAfter != "" && (len(page.Records) == 0 || page.NextAfter != page.Records[len(page.Records)-1].Key) {
					return &api.Error{Code: "data_loss", Message: "snapshot paged header cursor disagrees with last returned key"}
				}
			}
		}
		for j, record := range page.Records {
			if query.HeaderIndex == "" {
				if record.Header != nil {
					return &api.Error{Code: "data_loss", Message: "snapshot returned a projection instead of full Data"}
				}
			} else {
				if record.Header == nil || len(record.Data) != 0 || record.Header.Index != query.HeaderIndex || record.Header.Bytes < 0 {
					return &api.Error{Code: "data_loss", Message: "snapshot header representation differs from its exact query plan"}
				}
				if len(query.Keys) > 0 {
					if record.Key != query.Keys[j] {
						return &api.Error{Code: "data_loss", Message: "snapshot header representation differs from its exact query plan"}
					}
					switch {
					case record.Missing:
						if record.Deleted || record.Version != "0" || record.Header.Bytes != 0 || len(record.Header.Tuple) != 0 {
							return &api.Error{Code: "data_loss", Message: "snapshot missing header record violates representation contract"}
						}
					case record.Deleted:
						if !validPositiveVersion(record.Version) || len(record.Header.Tuple) != 0 {
							return &api.Error{Code: "data_loss", Message: "snapshot deleted header record violates representation contract"}
						}
					default:
						if !validPositiveVersion(record.Version) || !validHeaderTuple(record.Header.Tuple) {
							return &api.Error{Code: "data_loss", Message: "snapshot live header record violates version or tuple contract"}
						}
					}
				} else {
					if record.Deleted || record.Missing || !validCanonicalKey(record.Key) || !validPositiveVersion(record.Version) || !validHeaderTuple(record.Header.Tuple) || (query.After != "" && record.Key <= query.After) || (j > 0 && record.Key <= page.Records[j-1].Key) {
						return &api.Error{Code: "data_loss", Message: "snapshot paged header record violates ordering, version, tuple, or liveness contract"}
					}
				}
			}
		}
	}
	return nil
}
