package core

// partitionStructuredAttrs partitions a caller-owned attrs map in place into
// structured top-level groups (http, user, tenant, resource) and remaining
// extra attrs. Callers must pass a freshly built map they own exclusively.
func partitionStructuredAttrs(attrs map[string]any) (http map[string]any, user map[string]any, tenant map[string]any, resource map[string]any, extra map[string]any) {
	if len(attrs) == 0 {
		return nil, nil, nil, nil, nil
	}
	http = takeStructuredGroup(attrs, "http")
	user = takeStructuredGroup(attrs, "user")
	tenant = takeStructuredGroup(attrs, "tenant")
	resource = takeStructuredGroup(attrs, "resource")
	return http, user, tenant, resource, attrs
}

func takeStructuredGroup(attrs map[string]any, key string) map[string]any {
	raw, ok := attrs[key]
	if !ok {
		return nil
	}
	delete(attrs, key)
	group, _ := raw.(map[string]any)
	return group
}

// mergeHTTPPayload merges canonical HTTP fields into a caller-owned base map
// in place. Returns nil immediately when base is empty and all HTTP fields are empty.
func mergeHTTPPayload(base map[string]any, method, path, route string, statusCode int) map[string]any {
	if method == "" && path == "" && route == "" && statusCode == 0 {
		if len(base) == 0 {
			return nil
		}
		return base
	}
	if base == nil {
		base = make(map[string]any, 4)
	}
	if method != "" {
		base["method"] = method
	}
	if path != "" {
		base["path"] = path
	}
	if route != "" {
		base["route"] = route
	}
	if statusCode != 0 {
		base["status_code"] = statusCode
	}
	return base
}

func isNonEmptyMap(value map[string]any) bool {
	return len(value) > 0
}
