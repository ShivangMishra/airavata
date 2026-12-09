/**
*
* Licensed to the Apache Software Foundation (ASF) under one
* or more contributor license agreements. See the NOTICE file
* distributed with this work for additional information
* regarding copyright ownership. The ASF licenses this file
* to you under the Apache License, Version 2.0 (the
* "License"); you may not use this file except in compliance
* with the License. You may obtain a copy of the License at
*
* http://www.apache.org/licenses/LICENSE-2.0
*
* Unless required by applicable law or agreed to in writing,
* software distributed under the License is distributed on an
* "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
* KIND, either express or implied. See the License for the
* specific language governing permissions and limitations
* under the License.
 */

package controller

import (
	"net/http"
	"strconv"

	"github.com/apache/airavata/internal/httpx"

	dto "github.com/apache/airavata/api/data/dto"
	"github.com/apache/airavata/api/data/service"
)

// DataStorageController serves /api/v1/data-storages and the deprecated
// /api/v1/scp-data-storages façade over the same service.
type DataStorageController struct {
	svc *service.DataStorageService
}

// NewDataStorageController returns a handler delegating to svc.
func NewDataStorageController(svc *service.DataStorageService) *DataStorageController {
	return &DataStorageController{svc: svc}
}

// Register mounts both route families. /me and /shared-with-me take precedence over /{dataStorageId}.
func (h *DataStorageController) Register(mux *http.ServeMux) {
	mux.HandleFunc("GET /api/v1/data-storages", h.list)
	mux.HandleFunc("GET /api/v1/data-storages/me", h.listMine)
	mux.HandleFunc("GET /api/v1/data-storages/shared-with-me", h.listSharedWithMe)
	mux.HandleFunc("POST /api/v1/data-storages", h.create)
	mux.HandleFunc("GET /api/v1/data-storages/{dataStorageId}", h.get)
	mux.HandleFunc("PUT /api/v1/data-storages/{dataStorageId}", h.update)
	mux.HandleFunc("DELETE /api/v1/data-storages/{dataStorageId}", h.delete)
	mux.HandleFunc("GET /api/v1/data-storages/kinds", h.kinds)
	mux.HandleFunc("POST /api/v1/data-storages/{dataStorageId}/verify", h.verify)
	mux.HandleFunc("GET /api/v1/data-storages/{dataStorageId}/objects", h.objects)

	mux.HandleFunc("GET /api/v1/scp-data-storages", Deprecated(h.listSCP))
	mux.HandleFunc("GET /api/v1/scp-data-storages/me", Deprecated(h.listMineSCP))
	mux.HandleFunc("GET /api/v1/scp-data-storages/shared-with-me", Deprecated(h.listSharedWithMeSCP))
	mux.HandleFunc("POST /api/v1/scp-data-storages", Deprecated(h.createSCP))
	mux.HandleFunc("GET /api/v1/scp-data-storages/{dataStorageId}", Deprecated(h.getSCP))
	mux.HandleFunc("PUT /api/v1/scp-data-storages/{dataStorageId}", Deprecated(h.updateSCP))
	mux.HandleFunc("DELETE /api/v1/scp-data-storages/{dataStorageId}", Deprecated(h.deleteSCP))
}

// deprecationDate is when /scp-data-storages was deprecated (RFC 9745 structured date).
const deprecationDate = "@1795392000"

// Deprecated marks a façade response (RFC 9745) and names its successor (RFC 8288).
func Deprecated(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Deprecation", deprecationDate)
		w.Header().Add("Link", `</api/v1/data-storages>; rel="successor-version"`)
		next(w, r)
	}
}

func respond[T any](w http.ResponseWriter, r *http.Request, status int, v T, err error) {
	if err != nil {
		httpx.WriteError(w, r, err)
		return
	}
	httpx.WriteJSON(w, status, v)
}

func (h *DataStorageController) list(w http.ResponseWriter, r *http.Request) {
	out, err := h.svc.List(r.Context())
	respond(w, r, http.StatusOK, out, err)
}

func (h *DataStorageController) listMine(w http.ResponseWriter, r *http.Request) {
	out, err := h.svc.ListMine(r.Context())
	respond(w, r, http.StatusOK, out, err)
}

func (h *DataStorageController) listSharedWithMe(w http.ResponseWriter, r *http.Request) {
	out, err := h.svc.ListSharedWithMe(r.Context())
	respond(w, r, http.StatusOK, out, err)
}

func (h *DataStorageController) get(w http.ResponseWriter, r *http.Request) {
	out, err := h.svc.Get(r.Context(), r.PathValue("dataStorageId"))
	respond(w, r, http.StatusOK, out, err)
}

func (h *DataStorageController) create(w http.ResponseWriter, r *http.Request) {
	var req dto.DataStorageRequest
	if err := httpx.Bind(r, &req); err != nil {
		httpx.WriteError(w, r, err)
		return
	}
	out, err := h.svc.Create(r.Context(), &req)
	respond(w, r, http.StatusCreated, out, err)
}

func (h *DataStorageController) update(w http.ResponseWriter, r *http.Request) {
	var req dto.DataStorageRequest
	if err := httpx.Bind(r, &req); err != nil {
		httpx.WriteError(w, r, err)
		return
	}
	out, err := h.svc.Update(r.Context(), r.PathValue("dataStorageId"), &req)
	respond(w, r, http.StatusOK, out, err)
}

func (h *DataStorageController) delete(w http.ResponseWriter, r *http.Request) {
	err := h.svc.Delete(r.Context(), r.PathValue("dataStorageId"))
	respond[any](w, r, http.StatusNoContent, nil, err)
}

func (h *DataStorageController) kinds(w http.ResponseWriter, r *http.Request) {
	out, err := h.svc.Kinds(r.Context())
	respond(w, r, http.StatusOK, out, err)
}

func (h *DataStorageController) verify(w http.ResponseWriter, r *http.Request) {
	out, err := h.svc.Verify(r.Context(), r.PathValue("dataStorageId"))
	respond(w, r, http.StatusOK, out, err)
}

func (h *DataStorageController) objects(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	size := 0
	if v := q.Get("pageSize"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 {
			httpx.WriteError(w, r, httpx.BadRequest("pageSize must be a positive integer"))
			return
		}
		size = n
	}
	out, err := h.svc.Browse(r.Context(), r.PathValue("dataStorageId"), q.Get("prefix"), q.Get("pageToken"), size)
	respond(w, r, http.StatusOK, out, err)
}

func (h *DataStorageController) listSCP(w http.ResponseWriter, r *http.Request) {
	out, err := h.svc.ListSCP(r.Context())
	respond(w, r, http.StatusOK, out, err)
}

func (h *DataStorageController) listMineSCP(w http.ResponseWriter, r *http.Request) {
	out, err := h.svc.ListMineSCP(r.Context())
	respond(w, r, http.StatusOK, out, err)
}

func (h *DataStorageController) listSharedWithMeSCP(w http.ResponseWriter, r *http.Request) {
	out, err := h.svc.ListSharedWithMeSCP(r.Context())
	respond(w, r, http.StatusOK, out, err)
}

func (h *DataStorageController) getSCP(w http.ResponseWriter, r *http.Request) {
	out, err := h.svc.GetSCP(r.Context(), r.PathValue("dataStorageId"))
	respond(w, r, http.StatusOK, out, err)
}

func (h *DataStorageController) createSCP(w http.ResponseWriter, r *http.Request) {
	var req dto.SCPDataStorageRequest
	if err := httpx.Bind(r, &req); err != nil {
		httpx.WriteError(w, r, err)
		return
	}
	out, err := h.svc.CreateSCP(r.Context(), &req)
	respond(w, r, http.StatusCreated, out, err)
}

func (h *DataStorageController) updateSCP(w http.ResponseWriter, r *http.Request) {
	var req dto.SCPDataStorageRequest
	if err := httpx.Bind(r, &req); err != nil {
		httpx.WriteError(w, r, err)
		return
	}
	out, err := h.svc.UpdateSCP(r.Context(), r.PathValue("dataStorageId"), &req)
	respond(w, r, http.StatusOK, out, err)
}

func (h *DataStorageController) deleteSCP(w http.ResponseWriter, r *http.Request) {
	err := h.svc.DeleteSCP(r.Context(), r.PathValue("dataStorageId"))
	respond[any](w, r, http.StatusNoContent, nil, err)
}
