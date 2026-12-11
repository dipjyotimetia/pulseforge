package importer

import (
	"strings"
	"testing"
)

const oaDoc = `openapi: 3.0.3
info: {title: Pet Store, version: "1"}
servers:
  - url: https://{env}.pets.test/v1
    variables: {env: {default: api}}
security: [{bearerAuth: []}]
paths:
  /pets:
    get:
      operationId: listPets
      parameters:
        - {name: limit, in: query, required: true, schema: {type: integer, example: 20}}
        - {name: tag, in: query, schema: {type: string}}
      responses: {"200": {description: ok}}
    post:
      operationId: createPet
      requestBody:
        content:
          application/json:
            schema: {$ref: "#/components/schemas/Pet"}
      responses: {"201": {description: created}, "400": {description: bad}}
  /pets/{petId}:
    parameters:
      - {name: petId, in: path, required: true, schema: {type: string}}
    get:
      operationId: getPet
      security: []
      parameters:
        - {name: X-Req, in: header, required: true, example: abc}
      responses: {"2XX": {description: ok}}
    delete:
      deprecated: true
      responses: {"204": {description: gone}}
components:
  schemas:
    Pet:
      type: object
      properties:
        name: {type: string, example: Rex}
        age: {type: integer}
        tags: {type: array, items: {type: string}}
`

func TestOpenAPI(t *testing.T) {
	y, err := OpenAPI(oaDoc)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"name: Pet_Store",
		"allowHosts: [api.pets.test]",
		"name: listPets\n        op: http\n        kind: get\n        url: https://api.pets.test/v1/pets?limit=20\n",
		"name: createPet",
		`body: "{\"name\":\"Rex\",\"age\":1,\"tags\":[\"string\"]}"`,
		"Content-Type: application/json",
		"expectStatus: [201]",
		"url: https://api.pets.test/v1/pets/example\n",
		"X-Req: abc",
		`expectStatus: ["2xx"]`,
		"expectStatus: [204]",
		"# deprecated operation",
		"path parameter petId has no example",
		"needs auth (bearerAuth)",
	} {
		if !strings.Contains(y, want) {
			t.Errorf("missing %q in\n%s", want, y)
		}
	}
	if strings.Contains(y, "tag=") {
		t.Errorf("optional query parameter filled:\n%s", y)
	}
	// getPet sets security: [] (no auth): its step has no auth comment.
	if i := strings.Index(y, "name: getPet"); i < 0 || strings.Contains(y[i-120:i], "needs auth") {
		t.Errorf("getPet must not need auth:\n%s", y)
	}
	mustValidate(t, y)
	if _, err := OpenAPI("swagger: '2.0'\npaths: {}\n"); err == nil || !strings.Contains(err.Error(), "Swagger 2.0") {
		t.Fatalf("swagger 2: %v", err)
	}
	// JSON works too.
	if _, err := OpenAPI(`{"openapi":"3.1.0","info":{"title":"j"},"servers":[{"url":"http://h.test"}],"paths":{"/x":{"get":{"responses":{"200":{}}}}}}`); err != nil {
		t.Fatal(err)
	}
}
