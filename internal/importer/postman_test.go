package importer

import (
	"strings"
	"testing"
)

const pmCollectionJSON = `{
 "info": {"name": "Shop API", "schema": "https://schema.getpostman.com/json/collection/v2.1.0/collection.json"},
 "variable": [{"key": "baseUrl", "value": "https://api.shop.test"}, {"key": "ver", "value": "v1"}],
 "auth": {"type": "bearer", "bearer": [{"key": "token", "value": "{{accessToken}}", "type": "string"}]},
 "item": [
  {"name": "Auth", "item": [
   {"name": "Login", "request": {"auth": {"type": "noauth"}, "method": "POST",
     "header": [{"key": "Content-Type", "value": "application/json"}, {"key": "X-Off", "value": "1", "disabled": true}],
     "body": {"mode": "raw", "raw": "{\"user\": \"u1\"}", "options": {"raw": {"language": "json"}}},
     "url": {"raw": "{{baseUrl}}/{{ver}}/login", "host": ["{{baseUrl}}"], "path": ["{{ver}}", "login"]}},
    "event": [{"listen": "test", "script": {"exec": [
      "pm.test('ok', function () { pm.response.to.have.status(200); });",
      "var jsonData = pm.response.json();",
      "pm.environment.set(\"accessToken\", jsonData.data.token);",
      "pm.collectionVariables.set('sid', pm.response.headers.get('X-Session'));"]}}]}
  ]},
  {"name": "Items", "request": {"method": "GET", "header": [{"key": "X-S", "value": "{{sid}}"}],
    "url": {"raw": "{{baseUrl}}/{{ver}}/items?page=2&debug=1", "query": [{"key": "page", "value": "2"}, {"key": "debug", "value": "1", "disabled": true}]}}},
  {"name": "Form", "request": {"method": "PUT", "auth": {"type": "basic", "basic": [{"key": "username", "value": "a"}, {"key": "password", "value": "b"}]},
    "body": {"mode": "urlencoded", "urlencoded": [{"key": "q", "value": "x y"}]}, "url": "{{baseUrl}}/form/{{$guid}}"},
   "event": [{"listen": "prerequest", "script": {"exec": ["console.log(1)"]}}]}
 ]}`

func TestPostmanCollection(t *testing.T) {
	y, err := Postman(pmCollectionJSON)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"name: Shop_API",
		"allowHosts: [api.shop.test]",
		"name: Login\n        op: http\n        kind: post\n        url: https://api.shop.test/v1/login",
		`body: "{\"user\": \"u1\"}"`,
		"expectStatus: [200]",
		"{type: json_pointer, rule: /body/data/token, slot: 0}",
		"{type: header, rule: X-Session, slot: 1}",
		"url: https://api.shop.test/v1/items?page=2\n",
		`Authorization: "Bearer {{0}}"`,
		`X-S: "{{1}}"`,
		`Authorization: "Basic YTpi"`,
		"body: q=x+y",
		"dynamic variable {{$guid}}",
		"prerequest script on request",
	} {
		if !strings.Contains(y, want) {
			t.Errorf("missing %q in\n%s", want, y)
		}
	}
	if strings.Contains(y, "X-Off") || strings.Contains(y, "debug=1") {
		t.Errorf("disabled header or query kept:\n%s", y)
	}
	if strings.Count(y, "Authorization:") != 2 {
		t.Errorf("login is noauth; items inherit bearer; form uses basic:\n%s", y)
	}
	mustValidate(t, y)
	if _, err := Postman(`{"info":{"schema":"v1"},"item":[{}]}`); err == nil {
		t.Fatal("v1 schema accepted")
	}
}
