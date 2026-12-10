package httpapi

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"

	"github.com/overmindv/recommendations/internal/materialref"
	"github.com/overmindv/recommendations/internal/planner"
	"github.com/overmindv/recommendations/internal/savedplans"
)

func RegisterSavedPlans(router Router, token string, store savedplans.Store) {
	RegisterVerifiedSavedPlans(router, token, store, nil)
}

func RegisterVerifiedSavedPlans(router Router, token string, store savedplans.Store, catalog ResourceCatalog) {
	handle := func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", noStoreCache)
		w.Header().Set("Content-Type", jsonContentType)
		want := sha256.Sum256([]byte(token))
		got := sha256.Sum256([]byte(strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")))
		if token == "" || len(r.Header.Values("Authorization")) != 1 || !strings.HasPrefix(r.Header.Get("Authorization"), "Bearer ") || subtle.ConstantTimeCompare(want[:], got[:]) != 1 {
			writeJSON(w, 403, publicError{codePermissionDenied, permissionDeniedMessage})

			return
		}
		actor := r.Header.Get("X-User-ID")
		id := r.PathValue("id")
		op := r.PathValue("op")
		if len(r.Header.Values("X-User-ID")) > 1 || (actor != "" && !planner.ValidID(actor)) || (id != "" && !planner.ValidID(id)) {
			writeJSON(w, 400, publicError{codeInvalidArgument, invalidInputMessage})

			return
		}
		if actor == "" && (r.Method != http.MethodGet || id == "") {
			writeJSON(w, 403, publicError{codePermissionDenied, permissionDeniedMessage})

			return
		}
		if store == nil {
			writeJSON(w, 503, publicError{codeServiceUnavailable, serviceUnavailableMessage})

			return
		}
		var result any
		var err error
		if r.Method == http.MethodGet {
			if id == "" {
				result, err = store.List(r.Context(), actor)
			} else {
				result, err = store.Get(r.Context(), id, actor)
			}
		} else {
			r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
			d := json.NewDecoder(r.Body)
			d.DisallowUnknownFields()
			var in savedplans.Input
			var extra any
			if d.Decode(&in) != nil || d.Decode(&extra) != io.EOF {
				writeJSON(w, 400, publicError{codeInvalidArgument, invalidInputMessage})

				return
			}
			if id == "" || op == cloneOperation {
				if !planner.ValidID(in.ID) {
					writeJSON(w, 400, publicError{codeInvalidArgument, invalidInputMessage})

					return
				}
			}
			if id == "" || op == "refresh" {
				if !verifySavedInput(w, r, catalog, &in) {
					return
				}
			}
			if id == "" {
				result, err = store.Create(r.Context(), actor, in)
			} else if op == cloneOperation {
				result, err = store.Clone(r.Context(), id, actor, in.ID)
			} else {
				result, err = store.Change(r.Context(), id, actor, op, in)
			}
		}
		if err != nil {
			code, status := codeServiceUnavailable, 503
			switch {
			case errors.Is(err, savedplans.ErrNotFound):
				code, status = codeNotFound, 404
			case errors.Is(err, savedplans.ErrConflict):
				code, status = "CONFLICT", 409
			case errors.Is(err, savedplans.ErrInvalid):
				code, status = codeInvalidArgument, 400
			case errors.Is(err, savedplans.ErrLimit):
				code, status = "LIMIT_REACHED", 429
			}
			writeJSON(w, status, publicError{code, "Unable to update plan"})

			return
		}
		if plan, ok := result.(savedplans.Plan); ok {
			if catalog != nil {
				plan.Document, _ = filterSavedDocument(r.Context(), catalog, plan.Document, false)
			} else {
				plan.Document.Materials = externalMaterials(plan.Document.Materials)
			}
			result = plan
		}
		writeJSON(w, 200, result)
	}
	router.Handle("GET /v1/learning-plans", http.HandlerFunc(handle))
	router.Handle("GET /v1/learning-plans/{id}", http.HandlerFunc(handle))
	router.Handle("POST /v1/learning-plans", http.HandlerFunc(handle))
	router.Handle("POST /v1/learning-plans/{id}/{op}", http.HandlerFunc(handle))
}

func verifySavedInput(w http.ResponseWriter, r *http.Request, catalog ResourceCatalog, in *savedplans.Input) bool {
	if catalog == nil {
		for _, m := range in.Document.Materials {
			if materialref.Owned(m.ID) {
				writeJSON(w, 400, publicError{codeInvalidArgument, invalidInputMessage})

				return false
			}
		}

		return true
	}
	if err := savedplans.Validate(in.Document); err != nil {
		writeJSON(w, 400, publicError{codeInvalidArgument, invalidInputMessage})

		return false
	}
	verified, err := filterSavedDocument(r.Context(), catalog, in.Document, true)
	if err != nil {
		writeJSON(w, 503, publicError{codeServiceUnavailable, serviceUnavailableMessage})

		return false
	}
	in.Document = verified

	return true
}

func externalMaterials(in []savedplans.Material) []savedplans.Material {
	out := make([]savedplans.Material, 0, len(in))
	for _, m := range in {
		if !materialref.Owned(m.ID) {
			out = append(out, m)
		}
	}

	return out
}
