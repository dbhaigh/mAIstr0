package orchestrator

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/maistr0/maistr0/internal/memory"
)

func TestShardGroupHandlersExposeCreateListGetAndDelete(t *testing.T) {
	manager, _, _, _, _ := newTestShardManager(t, "")
	server := &Server{shards: manager}
	body, err := json.Marshal(testShardRequest())
	if err != nil {
		t.Fatal(err)
	}
	createResponse := httptest.NewRecorder()
	server.handleCreateShardGroup(createResponse, httptest.NewRequest(http.MethodPost, "/api/shards", bytes.NewReader(body)))
	if createResponse.Code != http.StatusCreated {
		t.Fatalf("create status = %d, body = %s", createResponse.Code, createResponse.Body.String())
	}
	var created ShardGroup
	if err := json.Unmarshal(createResponse.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}

	listResponse := httptest.NewRecorder()
	server.handleListShardGroups(listResponse, httptest.NewRequest(http.MethodGet, "/api/shards", nil))
	var listed struct {
		Groups []ShardGroup `json:"groups"`
	}
	if err := json.Unmarshal(listResponse.Body.Bytes(), &listed); err != nil {
		t.Fatal(err)
	}
	if listResponse.Code != http.StatusOK || len(listed.Groups) != 1 || listed.Groups[0].ID != created.ID {
		t.Fatalf("list status/body = %d/%+v", listResponse.Code, listed)
	}

	getResponse := httptest.NewRecorder()
	getRequest := httptest.NewRequest(http.MethodGet, "/api/shards/"+created.ID, nil)
	getRequest.SetPathValue("id", created.ID)
	server.handleGetShardGroup(getResponse, getRequest)
	if getResponse.Code != http.StatusOK {
		t.Fatalf("get status = %d, body = %s", getResponse.Code, getResponse.Body.String())
	}

	deleteResponse := httptest.NewRecorder()
	deleteRequest := httptest.NewRequest(http.MethodDelete, "/api/shards/"+created.ID, nil)
	deleteRequest.SetPathValue("id", created.ID)
	server.handleDeleteShardGroup(deleteResponse, deleteRequest)
	if deleteResponse.Code != http.StatusNoContent {
		t.Fatalf("delete status = %d, body = %s", deleteResponse.Code, deleteResponse.Body.String())
	}
}

func TestShardGroupActionHandlers(t *testing.T) {
	m, _, _, _, _ := newTestShardManager(t, "")
	group, err := m.Create(context.Background(), testShardRequest())
	if err != nil {
		t.Fatal(err)
	}
	s := &Server{shards: m}
	for _, test := range []struct {
		action, id, body string
		code             int
		state            ShardGroupState
	}{
		{"stop", group.ID, "", 200, ShardGroupStopped},
		{"start", group.ID, "", 200, ShardGroupReady},
		{"restart", group.ID, "", 200, ShardGroupReady},
		{"start", group.ID, "{}", 400, ""},
		{"unknown", group.ID, "", 404, ""},
		{"start", "missing", "", 404, ""},
	} {
		t.Run(test.action+test.id+test.body, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodPost, "/api/shards/"+test.id+"/"+test.action, strings.NewReader(test.body))
			r.SetPathValue("id", test.id)
			w := httptest.NewRecorder()
			s.handleShardGroupAction(w, r, test.action)
			if w.Code != test.code {
				t.Fatalf("status=%d body=%s", w.Code, w.Body.String())
			}
			if test.code == 200 {
				var got ShardGroup
				if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil || got.State != test.state || got.ID != group.ID {
					t.Fatalf("response=%+v err=%v", got, err)
				}
			}
		})
	}
}

func TestShardMembershipHTTPValidation(t *testing.T) {
	m, _, _, _, _ := newTestShardManager(t, "")
	group, err := m.Create(context.Background(), testShardRequest())
	if err != nil {
		t.Fatal(err)
	}
	server := &Server{shards: m}
	for _, body := range []string{`{}`, `{"node_ids":[]}`, `{"node_ids":["node-1"],"unexpected":1}`, `{"node_ids":["node-2"]}`} {
		request := httptest.NewRequest(http.MethodPost, "/api/shards/"+group.ID+"/members", strings.NewReader(body))
		request.SetPathValue("id", group.ID)
		response := httptest.NewRecorder()
		server.handleShardMembership(response, request)
		if response.Code != http.StatusBadRequest {
			t.Fatalf("body=%s status=%d: %s", body, response.Code, response.Body.String())
		}
	}
}

func TestCreateShardGroupManagesOnlyOnRequest(t *testing.T) {
	for _, autoManage := range []bool{false, true} {
		t.Run(fmt.Sprintf("auto_manage=%v", autoManage), func(t *testing.T) {
			manager, _, _, _, _ := newTestShardManager(t, "")
			reconciler, err := NewShardReconciler(
				memory.NewInMemoryStore().(ShardIntentStore), manager, &fakeShardProvisioner{},
			)
			if err != nil {
				t.Fatal(err)
			}
			server := &Server{shards: manager, shardIntents: reconciler}
			request := testShardRequest()
			request.AutoManage = autoManage
			body, err := json.Marshal(request)
			if err != nil {
				t.Fatal(err)
			}
			response := httptest.NewRecorder()
			server.handleCreateShardGroup(response, httptest.NewRequest(http.MethodPost, "/api/shards", bytes.NewReader(body)))
			if response.Code != http.StatusCreated {
				t.Fatalf("create = %d %s", response.Code, response.Body.String())
			}
			var created ShardGroup
			if err := json.Unmarshal(response.Body.Bytes(), &created); err != nil {
				t.Fatal(err)
			}
			intents := reconciler.Intents()
			if autoManage != (len(intents) == 1 && intents[0].DeploymentID == created.ID) {
				t.Fatalf("intents = %+v, want managed=%v", intents, autoManage)
			}

			deleteRequest := httptest.NewRequest(http.MethodDelete, "/api/shards/"+created.ID, nil)
			deleteRequest.SetPathValue("id", created.ID)
			deleted := httptest.NewRecorder()
			server.handleDeleteShardGroup(deleted, deleteRequest)
			if deleted.Code != http.StatusNoContent || len(reconciler.Intents()) != 0 {
				t.Fatalf("delete = %d, intents = %+v", deleted.Code, reconciler.Intents())
			}
		})
	}
}
