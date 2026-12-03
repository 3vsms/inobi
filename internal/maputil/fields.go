// Package maputil implements utility functions to interact with nested map[string]any structures.
package maputil

// Example: data={"user": {"id": 1}}, field=["user", "id"] -> 1
func GetNestedField(data map[string]any, field []string) any {
	var cur any = data
	for i := range field {
		m, ok := cur.(map[string]any)
		if !ok {
			return nil
		}
		cur = m[field[i]]
	}
	return cur
}

// Example: field=["user", "name"], val="admin" -> {"user": {"name": "admin"}}
func SetNestedField(data map[string]any, field []string, val any) {
	if len(field) == 0 {
		return
	}
	for i := range field[:len(field)-1] {
		existing, ok := data[field[i]]
		if !ok {
			m := make(map[string]any)
			data[field[i]] = m
			data = m
		} else if m, ok := existing.(map[string]any); ok {
			data = m
		} else {
			return
		}
	}
	data[field[len(field)-1]] = val
}
