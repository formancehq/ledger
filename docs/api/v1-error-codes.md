## v1 create-transaction error responses

The v1 create-transaction handler returns 4xx for the Numscript failures it previously let fall through to `500 INTERNAL`, using codes `openapi/v1.yaml` already defines. A script that does not parse returns `400 VALIDATION` and a postings list that does not parse returns `400 COMPILATION_FAILED`, following the split the handler already applied to compilation failures. A script that runs but cannot cover its postings returns `400 INSUFFICIENT_FUND`. The same requests on v2 already return 400, so a client error is reported as one instead of a server error a client retries. Every other error keeps its current status, and interpreter runtime errors stay on `500 INTERNAL`, because the interpreter also wraps storage failures as runtime errors.

This is recorded here because the v1 codes are part of the published contract in `openapi/v1.yaml` and this change alters observable responses without changing that contract.
