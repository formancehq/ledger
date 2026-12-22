package http

import (
	"context"
	"fmt"
	"net/http"
	"net/http/pprof"
	stdtime "time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel/trace"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	internalauth "github.com/formancehq/ledger/v3/internal/adapter/auth"
	"github.com/formancehq/ledger/v3/internal/pkg/sensitive"
	"github.com/formancehq/ledger/v3/internal/pkg/version"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

// APIVersionPrefix is the URL prefix under which business API routes are
// mounted. Ops endpoints (/health, /livez, /readyz, /clusterz, /_info,
// /debug/pprof) are intentionally not versioned.
const APIVersionPrefix = "/v3"

// NewHandler creates a new HTTP handler (router) for the ledger service.
// The authCfg parameter controls JWT authentication with read/write scopes:
// when Enabled is false, requests pass through without authentication.
type HandlerOption func(*handlerOptions)

type handlerOptions struct {
	redactor *sensitive.Service
}

// WithRedactor enables public response redaction for this handler.
func WithRedactor(redactor *sensitive.Service) HandlerOption {
	return func(options *handlerOptions) { options.redactor = redactor }
}

func NewHandler(logger logging.Logger, backend Backend, authCfg internalauth.AuthConfig, info version.Info, applyService servicepb.BucketServiceServer, opts ...HandlerOption) http.Handler {
	options := handlerOptions{}
	for _, option := range opts {
		option(&options)
	}
	r := chi.NewRouter()

	// Granular scope-bound middleware helpers
	requireLedgersRead := internalauth.RequireScope(authCfg, internalauth.ScopeLedgersRead)
	requireLedgersWrite := internalauth.RequireScope(authCfg, internalauth.ScopeLedgersWrite)
	requireIndexesRead := internalauth.RequireScope(authCfg, internalauth.ScopeIndexesRead)
	requireIndexesWrite := internalauth.RequireScope(authCfg, internalauth.ScopeIndexesWrite)
	requireTransactionsRead := internalauth.RequireScope(authCfg, internalauth.ScopeTransactionsRead)
	requireTransactionsWrite := internalauth.RequireScope(authCfg, internalauth.ScopeTransactionsWrite)
	requireNumscriptExecute := internalauth.RequireScope(authCfg, internalauth.ScopeExecuteNumscript)
	requireAccountsRead := internalauth.RequireScope(authCfg, internalauth.ScopeAccountsRead)
	requireAuditRead := internalauth.RequireScope(authCfg, internalauth.ScopeAuditRead)
	requireMetadataWrite := internalauth.RequireScope(authCfg, internalauth.ScopeMetadataWrite)
	requireOpsWrite := internalauth.RequireScope(authCfg, internalauth.ScopeOpsWrite)
	requireOpsRead := internalauth.RequireScope(authCfg, internalauth.ScopeOpsRead)
	requireQueriesRead := internalauth.RequireScope(authCfg, internalauth.ScopeQueriesRead)
	requireQueriesWrite := internalauth.RequireScope(authCfg, internalauth.ScopeQueriesWrite)
	requireKVRead := internalauth.RequireScope(authCfg, internalauth.ScopeKVRead)
	requireKVWrite := internalauth.RequireScope(authCfg, internalauth.ScopeKVWrite)

	// Return JSON for 405 Method Not Allowed (Chi default returns text/plain)
	r.MethodNotAllowed(func(w http.ResponseWriter, r *http.Request) {
		writeErrorResponse(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED",
			fmt.Errorf("method %s not allowed on %s", r.Method, r.URL.Path))
	})

	// Return JSON for 404 Not Found on unmatched routes
	r.NotFound(func(w http.ResponseWriter, r *http.Request) {
		writeErrorResponse(w, http.StatusNotFound, "ROUTE_NOT_FOUND",
			fmt.Errorf("no route matches %s %s", r.Method, r.URL.Path))
	})

	// Apply middlewares
	r.Use(
		middleware.RequestID,
		// middleware.RealIP is deprecated (IP spoofing risk — see
		// GHSA-3fxj-6jh8-hvhx). ledger sits behind exactly one reverse proxy
		// (the Traefik ingress) in every deployment, so trust its X-Forwarded-For
		// hop and no further. If that topology ever changes (e.g. an extra
		// proxy/mesh hop added in front), this trusted-proxy count must be
		// updated accordingly, or the resolved IP will be wrong.
		middleware.ClientIPFromXFFTrustedProxies(1),
		otelhttp.NewMiddleware("ledger-http-server"),
		loggerMiddleware(logger),
		middleware.RequestLogger(&chiLogFormatter{
			logger: logger,
		}),
		jsonRecoverer,
		maxBodySizeMiddleware(defaultMaxBodySize),
		// Before authentication: HTTPAuthMiddleware validates the JWT (a remote
		// JWKS fetch on a cache miss), which is preparation work the profiled
		// reads must account for and gRPC already does. See startRequestClock.
		startRequestClock,
		internalauth.HTTPAuthMiddleware(authCfg),
	)

	// Create server instance for handlers
	server := NewServer(logger, backend, authCfg, defaultBulkMaxSize, options.redactor)

	// Ops routes: not versioned (K8s probes, monitoring, profiling).
	// /health, /livez, /readyz, /_info are also exempted from auth in
	// HTTPAuthMiddleware.
	registerOpsRoutes := func(r chi.Router) {
		r.With(requireOpsRead).Route("/debug/pprof", func(r chi.Router) {
			r.Get("/", pprof.Index)
			r.Get("/cmdline", pprof.Cmdline)
			r.Get("/profile", pprof.Profile)
			r.Get("/symbol", pprof.Symbol)
			r.Get("/trace", pprof.Trace)
			r.Handle("/allocs", pprof.Handler("allocs"))
			r.Handle("/block", pprof.Handler("block"))
			r.Handle("/goroutine", pprof.Handler("goroutine"))
			r.Handle("/heap", pprof.Handler("heap"))
			r.Handle("/mutex", pprof.Handler("mutex"))
			r.Handle("/threadcreate", pprof.Handler("threadcreate"))
		})

		r.With(contentTypeMiddleware, utf8PathParamValidator).Group(func(r chi.Router) {
			r.Get("/health", server.handleHealth)
			r.Get("/livez", server.handleLivez)
			r.Get("/readyz", server.handleReadyz)
			r.Get("/clusterz", server.handleClusterz)
			r.Get("/_info", infoHandler(info))
		})
	}

	// Business API routes: mounted under APIVersionPrefix.
	registerAPIRoutes := func(r chi.Router) {
		r.With(contentTypeMiddleware, utf8PathParamValidator, readConsistency).Group(func(r chi.Router) {
			r.Post("/_/apply", signedRequest(knownQuery(server.handleAtomicApply(applyService))))

			// Profiled reads (EN-1859). Declared here, outside the scope groups
			// below, because chi applies group middleware BEFORE route
			// middleware: inside `r.With(requireXRead).Group(…)` the scope guard
			// would run first and authentication would fall outside the profile
			// window. The gRPC handlers start their profile before
			// internalauth.Authenticate, so HTTP must too — otherwise
			// prepare_duration_us, and through it server_duration_us, measures a
			// different span on each transport and the two stop being comparable.
			// The scope groups are therefore nested INSIDE the profile here, which
			// is also the only shape chi.Walk can see — the ordering test in
			// middleware_query_profile_test.go pins it, and a route-level
			// `r.With(guard).Get(…)` would be invisible to it.
			r.With(withQueryProfile).Group(func(r chi.Router) {
				r.With(requireTransactionsRead).Group(func(r chi.Router) {
					r.Get("/{ledgerName}/transactions", knownQuery(server.handleListTransactions, "pageSize", "cursor", "reverse", "startDate", "endDate", "filter"))
				})

				r.With(requireAccountsRead).Group(func(r chi.Router) {
					r.Get("/{ledgerName}/accounts", knownQuery(server.handleListAccounts, "pageSize", "cursor", "reverse", "filter"))
					r.Get("/{ledgerName}/volumes", knownQuery(server.handleAggregateVolumes, "filter", "useMaxPrecision", "groupByPrefixes", "collapseColors"))
				})

				r.With(requireQueriesRead).Group(func(r chi.Router) {
					r.Post("/{ledgerName}/prepared-queries/{queryName}/execute", knownQuery(server.handleExecutePreparedQuery, "pageSize", "cursor", "reverse"))
				})
			})

			r.With(requireQueriesRead).Group(func(r chi.Router) {
				r.Post("/numscripts/analyze", knownQuery(server.handleAnalyzeNumscript))
			})

			// Ledgers read scope
			r.With(requireLedgersRead).Group(func(r chi.Router) {
				r.Get("/", knownQuery(server.handleListAllLedgers, "pageSize", "cursor", "reverse"))
				r.Get("/{ledgerName}", knownQuery(server.handleGetLedger))
				r.Get("/{ledgerName}/stats", knownQuery(server.handleGetLedgerStats))
				r.Get("/{ledgerName}/logs", knownQuery(server.handleListLedgerLogs, "pageSize", "cursor", "reverse", "startDate", "endDate", "filter"))
				r.Get("/{ledgerName}/numscripts", knownQuery(server.handleListNumscripts, "pageSize", "cursor", "reverse"))
				r.Get("/{ledgerName}/numscripts/{name}", knownQuery(server.handleGetNumscript, "version"))
				r.Get("/{ledgerName}/numscripts/{name}/usage", knownQuery(server.handleGetNumscriptUsage))
				r.Get("/{ledgerName}/numscripts/{name}/versions", knownQuery(server.handleListNumscriptVersions))
				r.Get("/{ledgerName}/indexes/{canonicalId}/inspect", knownQuery(server.handleInspectIndex, "mode", "pageSize", "cursor"))
			})
			r.With(requireIndexesRead).Group(func(r chi.Router) {
				r.Get("/{ledgerName}/indexes", knownQuery(server.handleListLedgerIndexes))
				r.Get("/{ledgerName}/indexes/{canonicalId}", knownQuery(server.handleGetIndex))
				r.Get("/{ledgerName}/indexes/{canonicalId}/status", knownQuery(server.handleGetIndexEntryStatus))
			})

			// Ledger KV has dedicated read and write scopes.
			r.With(requireKVRead).Group(func(r chi.Router) {
				r.Get("/{ledgerName}/kv/{key}", knownQuery(server.handleGetKV))
			})

			// Transactions read scope
			r.With(requireTransactionsRead).Group(func(r chi.Router) {
				r.Get("/{ledgerName}/transactions/{transactionId}", knownQuery(server.handleGetTransaction))
			})

			// Audit read scope. Audit reads are cluster/bucket-wide (a proposal can
			// touch several ledgers), so these routes are NOT under {ledgerName};
			// ledger scope is expressed via the `filter` query parameter. They live
			// under the reserved `/v3/_/…` system segment so they cannot collide
			// with `/v3/{ledgerName}` routes: the ledger name `_` is reserved at
			// admission (admission.ErrLedgerNameReservedPrefix), keeping the system
			// namespace `/v3/_/…` and the ledger namespace disjoint by construction.
			r.With(requireAuditRead).Group(func(r chi.Router) {
				r.Get("/_/audit-entries", knownQuery(server.handleListAuditEntries, "pageSize", "cursor", "reverse", "filter"))
				r.Get("/_/audit-entries/{sequence}", knownQuery(server.handleGetAuditEntry))
			})

			// Ops read scope — bucket-wide reads not tied to a single ledger.
			//
			// These live under the reserved `_` path segment (`/v3/_/logs`,
			// `/v3/_/indexes`, …) so they cannot collide with
			// `/v3/{ledgerName}` routes: the ledger name `_` is reserved
			// (admission.ErrLedgerNameReservedPrefix), so the system namespace
			// `/v3/_/…` and the ledger namespace `/v3/{ledgerName}/…` are
			// disjoint by construction. Adding a new bucket-wide route under
			// `/_` therefore needs no extra reserved-name bookkeeping — the `_`
			// segment is the single, permanent guard.
			r.With(requireOpsRead).Route("/_", func(r chi.Router) {
				r.Get("/logs/{sequence}", knownQuery(server.handleGetLog))
				r.Get("/events-sinks", knownQuery(server.handleGetEventsSinks))
				r.Get("/signing-keys", knownQuery(server.handleListSigningKeys, "pageSize", "cursor", "reverse"))
				r.Get("/signing-config", knownQuery(server.handleGetSigningConfig))
			})
			r.With(requireIndexesRead).Group(func(r chi.Router) {
				r.Get("/_/indexes", knownQuery(server.handleListBucketIndexes, "scope"))
				r.Get("/_/indexes/status", knownQuery(server.handleGetIndexStatus, "ledger"))
				r.Get("/_/indexes/{canonicalId}", knownQuery(server.handleGetBucketIndex))
				r.Get("/_/indexes/{canonicalId}/status", knownQuery(server.handleGetBucketIndexEntryStatus))
			})

			// Ops mutations use the same scope as their gRPC Apply requests.
			r.With(requireOpsWrite).Group(func(r chi.Router) {
				r.Post("/_/events-sinks", knownMutationQuery(server.handleAddEventsSink))
				r.Delete("/_/events-sinks/{sinkName}", knownQuery(server.handleRemoveEventsSink, "controllerId"))
			})

			// Accounts read scope
			r.With(requireAccountsRead).Group(func(r chi.Router) {
				r.Get("/{ledgerName}/accounts/{address}", knownQuery(server.handleGetAccount, "collapseColors"))
				r.Get("/{ledgerName}/metadata-schema", knownQuery(server.handleGetMetadataSchema))
				r.Get("/{ledgerName}/analyze-accounts", knownQuery(server.handleAnalyzeAccounts, "variableThreshold"))
				r.Get("/{ledgerName}/analyze-transactions", knownQuery(server.handleAnalyzeTransactions, "variableThreshold"))
				r.Get("/{ledgerName}/account-types", knownQuery(server.handleListAccountTypes))
				r.Get("/{ledgerName}/account-types/{typeName}", knownQuery(server.handleGetAccountType))
			})

			// Ledgers write scope
			r.With(requireLedgersWrite).Group(func(r chi.Router) {
				r.Post("/{ledgerName}", knownMutationQuery(server.handleCreateLedger))
				r.Delete("/{ledgerName}", knownQuery(server.handleDeleteLedger))
				r.Post("/{ledgerName}/promote", knownMutationQuery(server.handlePromoteLedger))
				r.Put("/{ledgerName}/numscripts/{name}", knownMutationQuery(server.handleSaveNumscript))
			})
			r.With(requireIndexesWrite).Group(func(r chi.Router) {
				r.Post("/_/indexes", knownMutationQuery(server.handleCreateBucketIndex))
				r.Delete("/_/indexes/{canonicalId}", knownQuery(server.handleDropBucketIndex))
				r.Post("/{ledgerName}/indexes", knownMutationQuery(server.handleCreateIndex))
				r.Delete("/{ledgerName}/indexes/{canonicalId}", knownQuery(server.handleDropIndex))
			})

			r.With(requireKVWrite).Group(func(r chi.Router) {
				r.Put("/{ledgerName}/kv/{key}", knownQuery(server.handlePutKV))
				r.Delete("/{ledgerName}/kv/{key}", knownQuery(server.handleDeleteKV))
			})

			// Transactions write scope
			r.With(requireTransactionsWrite).Group(func(r chi.Router) {
				r.Post("/{ledgerName}/transactions", signedRequest(knownMutationQuery(server.handleCreateTransaction)))
				r.Post("/{ledgerName}/transactions/{transactionId}/revert", signedRequest(knownMutationQuery(server.handleRevertTransaction)))
			})
			r.With(requireNumscriptExecute).Post("/{ledgerName}/numscripts/execute", signedRequest(knownQuery(server.handleExecuteNumscript)))

			// Metadata write scope
			r.With(requireMetadataWrite).Group(func(r chi.Router) {
				r.Post("/{ledgerName}/transactions/{transactionId}/metadata", signedRequest(knownQuery(server.handleSaveTransactionMetadata)))
				r.Delete("/{ledgerName}/transactions/{transactionId}/metadata/{key}", signedRequest(knownQuery(server.handleDeleteTransactionMetadata)))
				r.Post("/{ledgerName}/accounts/{address}/metadata", knownQuery(server.handleSaveAccountMetadata))
				r.Delete("/{ledgerName}/accounts/{address}/metadata/{key}", knownQuery(server.handleDeleteAccountMetadata))
				r.Post("/{ledgerName}/metadata", knownQuery(server.handleSaveLedgerMetadata))
				r.Delete("/{ledgerName}/metadata/{key}", knownQuery(server.handleDeleteLedgerMetadata))
				r.Put("/{ledgerName}/metadata-schema/{targetType}/{key}", knownQuery(server.handleSetMetadataType))
				r.Delete("/{ledgerName}/metadata-schema/{targetType}/{key}", knownQuery(server.handleRemoveMetadataType))
				r.Post("/{ledgerName}/account-types", knownQuery(server.handleAddAccountType))
				r.Delete("/{ledgerName}/account-types/{typeName}", knownQuery(server.handleRemoveAccountType))
				r.Put("/{ledgerName}/account-types/default-enforcement-mode", knownQuery(server.handleSetDefaultEnforcementMode))
			})

			// Bulk endpoint: per-element scope check handled inside the handler
			r.Post("/{ledgerName}/bulk", signedRequest(knownMutationQuery(server.handleBulk, "continueOnFailure", "atomic")))

			// Prepared queries (read)
			r.With(requireQueriesRead).Group(func(r chi.Router) {
				r.Get("/{ledgerName}/prepared-queries", knownQuery(server.handleListPreparedQueries))
			})

			// Prepared queries (write)
			r.With(requireQueriesWrite).Group(func(r chi.Router) {
				r.Post("/{ledgerName}/prepared-queries", knownQuery(server.handleCreatePreparedQuery))
				r.Put("/{ledgerName}/prepared-queries/{queryName}", knownQuery(server.handleUpdatePreparedQuery))
				r.Delete("/{ledgerName}/prepared-queries/{queryName}", knownQuery(server.handleDeletePreparedQuery))
			})
		})
	}

	registerOpsRoutes(r)
	r.Route(APIVersionPrefix, registerAPIRoutes)

	return r
}

// loggerMiddleware injects the configured logger into the request context so
// downstream handlers and the error-sanitization boundary (jsonRecoverer,
// writeInternalServerError) can resolve it via logging.FromContext. Without
// this, FromContext degrades to a bare stderr logger because neither the chi
// stack nor httpserver.NewHook propagates the app logger into request contexts.
func loggerMiddleware(logger logging.Logger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			next.ServeHTTP(w, r.WithContext(logging.ContextWithLogger(r.Context(), logger)))
		})
	}
}

// contentTypeMiddleware sets Content-Type header for JSON responses
// For 204 No Content responses, no Content-Type header is set.
func contentTypeMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Wrap the response writer to intercept WriteHeader calls
		rw := &contentTypeResponseWriter{ResponseWriter: w}
		next.ServeHTTP(rw, r)
	})
}

// contentTypeResponseWriter wraps http.ResponseWriter to set Content-Type automatically.
type contentTypeResponseWriter struct {
	http.ResponseWriter

	statusCode  int
	wroteHeader bool
}

func (rw *contentTypeResponseWriter) WriteHeader(code int) {
	if !rw.wroteHeader {
		rw.statusCode = code
		rw.wroteHeader = true

		// Set Content-Type to application/json if:
		// 1. Status code is not 204 No Content
		// 2. Content-Type hasn't been explicitly set
		if code != http.StatusNoContent && rw.ResponseWriter.Header().Get("Content-Type") == "" {
			rw.ResponseWriter.Header().Set("Content-Type", "application/json")
		}

		rw.ResponseWriter.WriteHeader(code)
	}
}

func (rw *contentTypeResponseWriter) Write(b []byte) (int, error) {
	if !rw.wroteHeader {
		rw.WriteHeader(http.StatusOK)
	}

	return rw.ResponseWriter.Write(b)
}

type chiLogFormatter struct {
	logger logging.Logger
}

func (c chiLogFormatter) NewLogEntry(r *http.Request) middleware.LogEntry {
	fields := map[string]any{}
	if span := trace.SpanFromContext(r.Context()); span.SpanContext().IsValid() {
		fields["trace_id"] = span.SpanContext().TraceID()
		fields["span_id"] = span.SpanContext().SpanID()
	}

	return chiLogEntry{
		logger: c.logger.WithContext(r.Context()).WithFields(fields),
		ctx:    r.Context(),
	}
}

var _ middleware.LogFormatter = (*chiLogFormatter)(nil)

type chiLogEntry struct {
	logger logging.Logger
	ctx    context.Context
}

func (c chiLogEntry) Write(status, bytes int, _ http.Header, elapsed stdtime.Duration, extra any) {
	if c.logger.Enabled(logging.TraceLevel) {
		fields := map[string]any{
			"status":  status,
			"bytes":   bytes,
			"elapsed": elapsed,
		}
		if extra != nil {
			fields["extra"] = extra
		}

		c.logger.WithFields(fields).Tracef("HTTP request completed")
	}
}

func (c chiLogEntry) Panic(v any, stack []byte) {
	c.logger.Errorf("Panicked: %v", v)

	_, _ = c.logger.Writer().Write(stack)
	if span := trace.SpanFromContext(c.ctx); span.SpanContext().IsValid() {
		span.RecordError(fmt.Errorf("%s", v), trace.WithStackTrace(true))
	}
}
