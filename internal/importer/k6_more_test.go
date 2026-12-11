package importer

import (
	"strings"
	"testing"
)

func TestK6TemplatesParamsBodiesAndCaptures(t *testing.T) {
	src := `import http from 'k6/http';
import { check } from 'k6';
const BASE = __ENV.BASE_URL || 'https://api.shop.test';
const API = BASE + '/v1';
const hdrs = { 'Content-Type': 'application/json', 'X-Client': "k6" };
export const options = { vus: 5, duration: '1m' };
export default function () {
  // http.get('https://commented.test/') is a comment
  const login = http.post(` + "`${API}/login`" + `, JSON.stringify({ user: 'u1', pass: 'p' }), { headers: hdrs, tags: { name: 'login' } });
  const token = login.json('data.token');
  const sid = login.headers['X-Session'];
  http.get(API + '/items?page=' + 2, { headers: { Authorization: ` + "`Bearer ${token}`" + `, 'X-S': sid } });
  http.put(` + "`${API}/cart/${__ENV.CART}`" + `, { sku: 'A-1', qty: 2 });
  http.del(BASE + '/cart');
  http.request('PATCH', API + '/me', '{"a":1}');
}
`
	y, err := K6(src)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"allowHosts: [api.shop.test]",
		"name: login\n        op: http\n        kind: post\n        url: https://api.shop.test/v1/login",
		"Content-Type: application/json",
		"X-Client: k6",
		`body: "{\"user\":\"u1\",\"pass\":\"p\"}"`,
		"{type: json_pointer, rule: /data/token, slot: 0}",
		"{type: header, rule: X-Session, slot: 1}",
		"url: https://api.shop.test/v1/items?page=2\n",
		"Authorization: \"Bearer {{0}}\"",
		"X-S: \"{{1}}\"",
		"kind: put\n        url: \"https://api.shop.test/v1/cart/${__ENV.CART}\"",
		"body: qty=2&sku=A-1\n",
		"Content-Type: application/x-www-form-urlencoded",
		"kind: delete\n        url: https://api.shop.test/cart",
		"kind: patch\n        url: https://api.shop.test/v1/me",
		"not resolved, left as ${...}: __ENV.CART",
		"workload: vus:5\n",
	} {
		if !strings.Contains(y, want) {
			t.Errorf("missing %q in\n%s", want, y)
		}
	}
	if strings.Contains(y, "commented.test") {
		t.Errorf("a call in a comment was imported:\n%s", y)
	}
	mustValidate(t, y)
}
