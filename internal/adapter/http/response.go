package http

import (
	"encoding/base64"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"math"
	"mime"
	"net/http"
	"strconv"
	"strings"

	"google.golang.org/protobuf/proto"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/adapter/apitrace"
	"github.com/formancehq/ledger/v3/internal/adapter/json"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/query"
)

const typedMetadataMediaType = "application/vnd.formance.typed-metadata+json"

// wantsTypedMetadataResponse selects the explicit media type from an Accept
// list, while leaving ordinary JSON as the default and honoring quality zero.
func wantsTypedMetadataResponse(r *http.Request) bool {
	if r == nil {
		return false
	}
	typedQuality, jsonQuality := -1.0, -1.0
	jsonSpecificity := -1
	for _, header := range r.Header.Values("Accept") {
		for item := range strings.SplitSeq(header, ",") {
			mediaType, params, err := mime.ParseMediaType(strings.TrimSpace(item))
			if err != nil {
				continue
			}
			quality := 1.0
			if raw, ok := params["q"]; ok {
				quality, err = strconv.ParseFloat(raw, 64)
				if err != nil || math.IsNaN(quality) || quality < 0 || quality > 1 {
					continue
				}
			}
			switch {
			case strings.EqualFold(mediaType, typedMetadataMediaType):
				typedQuality = max(typedQuality, quality)
			case strings.EqualFold(mediaType, "application/json"):
				if jsonSpecificity < 2 {
					jsonSpecificity, jsonQuality = 2, quality
				} else {
					jsonQuality = max(jsonQuality, quality)
				}
			case strings.EqualFold(mediaType, "application/*"):
				if jsonSpecificity < 1 {
					jsonSpecificity, jsonQuality = 1, quality
				} else if jsonSpecificity == 1 {
					jsonQuality = max(jsonQuality, quality)
				}
			case mediaType == "*/*":
				if jsonSpecificity < 0 {
					jsonSpecificity, jsonQuality = 0, quality
				} else if jsonSpecificity == 0 {
					jsonQuality = max(jsonQuality, quality)
				}
			}
		}
	}

	return typedQuality > 0 && typedQuality >= jsonQuality
}

func metadataResponseMarshalers(r *http.Request) *jsonv2.Marshalers {
	if !wantsTypedMetadataResponse(r) {
		return nil
	}

	return jsonv2.JoinMarshalers(jsonv2.MarshalToFunc(func(enc *jsontext.Encoder, value commonpb.HTTPMetadataValue) error {
		typed, err := commonpb.MetadataValueToTypedAny(value.Value)
		if err != nil {
			return err
		}

		return json.MarshalEncode(enc, typed)
	}), jsonv2.MarshalToFunc(func(enc *jsontext.Encoder, value *commonpb.SavedLedgerMetadataLog) error {
		metadata := commonpb.MetadataToHTTPMap(value.GetMetadata())
		if metadata == nil {
			metadata = map[string]any{}
		}

		return json.MarshalEncode(enc, struct {
			Ledger   string         `json:"ledger"`
			Metadata map[string]any `json:"metadata"`
		}{Ledger: value.GetLedger(), Metadata: metadata})
	}))
}

func responseJSONOptions(r *http.Request) jsonv2.Options {
	metadata := metadataResponseMarshalers(r)
	if metadata == nil {
		return bigIntegerEncoding(r)
	}

	return jsonv2.WithMarshalers(jsonv2.JoinMarshalers(bigIntegerResponseMarshalers(r), metadata))
}

func metadataResponseContentType(r *http.Request) string {
	if wantsTypedMetadataResponse(r) {
		return typedMetadataMediaType
	}

	return "application/json"
}

// ErrorResponse represents an error response structure.
type ErrorResponse struct {
	ErrorCode    string `json:"errorCode"`
	ErrorMessage string `json:"errorMessage"`
}

// BaseResponse represents a successful response structure with data wrapper.
type BaseResponse[T any] struct {
	Data T `json:"data"`
}

// writeJSONResponse writes a JSON response with the given status code and data.
// It streams JSON directly into the ResponseWriter with request-scoped
// large-integer options, avoiding an intermediate byte buffer.
func writeJSONResponse(w http.ResponseWriter, r *http.Request, statusCode int, data any) {
	w.Header().Add("Vary", "Accept")
	w.Header().Set("Content-Type", metadataResponseContentType(r))
	w.WriteHeader(statusCode)

	if err := json.MarshalWriteWithOptions(w, data, responseJSONOptions(r)); err != nil {
		// Receipt mode has not sent headers yet: discard the captured result
		// instead of authenticating an encoder error under a success status.
		if captured, ok := w.(*publicReceiptWriter); ok {
			captured.err = err

			return
		}
		// Headers already sent; log but can't change the status code.
		_, _ = fmt.Fprintf(w, `{"errorCode":"INTERNAL_ERROR","errorMessage":"failed to marshal response: %s"}`, err.Error())
	}
}

// writeErrorResponse writes an error response with the given status code, error code, and error.
func writeErrorResponse(w http.ResponseWriter, statusCode int, errorCode string, err error) {
	errorMsg := ""
	if err != nil {
		errorMsg = err.Error()
	}

	writeJSONResponse(w, nil, statusCode, ErrorResponse{
		ErrorCode:    errorCode,
		ErrorMessage: errorMsg,
	})
}

// writeOK writes a 200 OK response with the given data wrapped in BaseResponse.
func writeOK(w http.ResponseWriter, r *http.Request, data any) {
	writeJSONResponse(w, r, http.StatusOK, BaseResponse[any]{
		Data: data,
	})
}

// writeCreated writes a 201 Created response with the given data wrapped in BaseResponse.
func writeCreated(w http.ResponseWriter, r *http.Request, data any) {
	writeJSONResponse(w, r, http.StatusCreated, BaseResponse[any]{
		Data: data,
	})
}

// writeOKChecked writes a 200 OK response like writeOK, but marshals the body
// to a buffer BEFORE writing any header, so a marshal failure is routed through
// handleError (a clean 500 with no partial body) instead of being appended to
// an already-committed 200 stream.
//
// This matters for the audit surface: audit DTOs render chain-bound submessages
// (callerSnapshot, idempotency, signature) via the generated JSON projection,
// whose MarshalJSON can genuinely fail (e.g. invalid UTF-8) and MUST propagate as an error rather than
// a valid-looking truncated record (invariant #7).
//
// The transactions list and single-log routes are the second
// legitimate caller (EN-1622): their payload types carry a hand-written
// MarshalJSON that marshals a metadata map and can genuinely fail, so the
// streaming writeOK would append an error object to an already-committed 200.
// LedgerInfo reads also use this path (EN-2780): enum validation and nested
// mirror configuration marshaling can fail.
// The remaining list/get handlers keep writeOK: their struct marshaling cannot
// fail, so buffering would only add an allocation.
func writeOKChecked(w http.ResponseWriter, r *http.Request, data any) {
	writeOKCheckedEncoded(w, r, data, func(value any) ([]byte, error) {
		return json.MarshalWithOptions(value, responseJSONOptions(r))
	})
}

func writeOKCheckedEncoded(w http.ResponseWriter, r *http.Request, data any, marshal func(any) ([]byte, error)) {
	writeCheckedJSONResponse(w, r, BaseResponse[any]{Data: data}, marshal)
}

func writeCheckedJSONResponse(w http.ResponseWriter, r *http.Request, value any, marshal func(any) ([]byte, error)) {
	body, err := marshal(value)
	if err != nil {
		handleError(w, r, err)

		return
	}

	w.Header().Add("Vary", "Accept")
	w.Header().Set("Content-Type", metadataResponseContentType(r))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(body)
}

// writeBadRequest writes a 400 Bad Request response.
// If the underlying error is a MaxBytesError (body too large), it writes
// 413 Request Entity Too Large instead.
func writeBadRequest(w http.ResponseWriter, errorCode string, err error) {
	if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
		writeErrorResponse(w, http.StatusRequestEntityTooLarge, "BODY_TOO_LARGE", err)

		return
	}

	writeErrorResponse(w, http.StatusBadRequest, errorCode, err)
}

// writeInternalServerError writes a 500 Internal Server Error response.
//
// The raw err is logged server-side with a correlation ID; the client only
// receives a generic message carrying that same ID. This is the sanitization
// boundary for handleError's fallthrough: any non-domain error (wrapped Pebble
// errors, filesystem paths, invariant strings) must never reach the client
// (mirrors the gRPC adapter's convertToGRPCError default branch, #375).
func writeInternalServerError(w http.ResponseWriter, r *http.Request, err error) {
	id := correlationID(r)
	recordHTTPInternalError(r, id, err)

	writeErrorResponse(
		w,
		http.StatusInternalServerError,
		"INTERNAL_ERROR",
		fmt.Errorf("internal server error (correlation ID: %s)", id),
	)
}

func recordHTTPInternalError(r *http.Request, correlationID string, err error) {
	fields := apitrace.Fields(r.Context())
	fields["correlation_id"] = correlationID
	logging.FromContext(r.Context()).WithFields(fields).Errorf("HTTP internal handler error: %v", err)
	apitrace.Stamp(r.Context(), correlationID, err)
}

// queryParamBool returns true if the query parameter exists and is "true".
func queryParamBool(r *http.Request, key string) bool {
	return r.URL.Query().Get(key) == "true"
}

const (
	httpHeaderQueryProfile       = "X-Query-Profile"
	httpHeaderQueryProfileResult = "X-Query-Profile-Result"
)

// wantsHTTPProfile returns true if the client sent the X-Query-Profile header.
func wantsHTTPProfile(r *http.Request) bool {
	return r.Header.Get(httpHeaderQueryProfile) != ""
}

// finishProfile stops the request clock and, when the caller asked for it,
// publishes the profile in the X-Query-Profile-Result response header.
//
// Call it once the response value is fully assembled and BEFORE handing it to a
// response writer, because headers must be flushed ahead of the body.
//
// Success paths only, unlike the gRPC handlers which emit on every return. The
// asymmetry is deliberate: on gRPC the profile also feeds the slow-query log, so
// a slow *failure* is worth capturing, whereas HTTP has no such consumer — the
// only reader is a caller who explicitly asked, and every HTTP error already
// returns a structured ErrorResponse through the shared handleError writer.
// Threading a profile through that writer for all HTTP handlers, profiled or not,
// buys a diagnostic header on responses that already explain themselves.
//
// That ordering is also why HTTP reports no delivery phase: the body write
// happens strictly after this header is committed and cannot be measured. Only
// the marshal step could be, and only by buffering the body — but the profiled
// routes use three different writers (writeOK, writeOKChecked,
// writeJSONResponse) whose encoders differ in HTML escaping and map-key
// ordering, so routing them through one buffered marshaller would silently
// change their JSON output. Measuring a partial number is not worth an
// unrelated wire change; server_duration_us excludes row serialisation on gRPC
// too, so the cross-surface definition stays identical either way.
func finishProfile(w http.ResponseWriter, r *http.Request, profile *query.QueryProfile) {
	profile.Finish()

	if wantsHTTPProfile(r) {
		writeProfileHeader(w, profile)
	}
}

// writeProfileHeader serializes the query profile as base64-encoded protobuf
// and sets it as the X-Query-Profile-Result response header.
func writeProfileHeader(w http.ResponseWriter, profile *query.QueryProfile) {
	if profile == nil {
		return
	}

	pb := profile.ToProto()

	data, err := proto.Marshal(pb)
	if err != nil {
		return
	}

	w.Header().Set(httpHeaderQueryProfileResult, base64.StdEncoding.EncodeToString(data))
}
