package postgres

import (
	"fmt"
	"reflect"
	"regexp"
	"sort"
	"strings"

	"gorm.io/gorm"
)

var validColumnIdent = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]*$`)

type whereClause struct {
	query string
	args  []interface{}
}

// normalizeColumnName strips a single leading "data." prefix, validates the
// resulting SQL identifier, and returns a double-quoted Postgres column name
// preserving the original casing.
func normalizeColumnName(field string) (string, error) {
	col := strings.TrimSpace(field)
	col = strings.TrimPrefix(col, "data.")
	if col == "" || !validColumnIdent.MatchString(col) {
		return "", fmt.Errorf("invalid column name %q", field)
	}
	return fmt.Sprintf(`"%s"`, col), nil
}

// unwrapFilterQ extracts filter["q"] when present as a map, otherwise returns filter.
func unwrapFilterQ(filter map[string]interface{}) map[string]interface{} {
	if filter == nil {
		return nil
	}
	if q, ok := filter["q"].(map[string]interface{}); ok {
		return q
	}
	return filter
}

// translateOrderBy converts Worksmart/gostore OrderBy specs (e.g. "-data.scraped_at",
// "+data.title", "created_at") into safe Postgres ORDER BY expressions.
func translateOrderBy(orderBy []string) ([]string, error) {
	if len(orderBy) == 0 {
		return nil, nil
	}
	orders := make([]string, 0, len(orderBy))
	for _, raw := range orderBy {
		entry := strings.TrimSpace(raw)
		if entry == "" {
			continue
		}
		dir := "ASC"
		field := entry
		if strings.HasPrefix(entry, "-") {
			dir = "DESC"
			field = strings.TrimPrefix(entry, "-")
		} else if strings.HasPrefix(entry, "+") {
			dir = "ASC"
			field = strings.TrimPrefix(entry, "+")
		}
		quotedCol, err := normalizeColumnName(field)
		if err != nil {
			return nil, fmt.Errorf("invalid orderBy field %q: %w", raw, err)
		}
		orders = append(orders, fmt.Sprintf("%s %s", quotedCol, dir))
	}
	return orders, nil
}

// translateFilter converts a Worksmart/gostore filter map into parameterized
// GORM WHERE clauses. Keys are iterated in sorted order for deterministic output.
func translateFilter(filter map[string]interface{}) ([]whereClause, error) {
	q := unwrapFilterQ(filter)
	if len(q) == 0 {
		return nil, nil
	}
	return translateFilterMap(q)
}

func translateFilterMap(m map[string]interface{}) ([]whereClause, error) {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	var clauses []whereClause
	for _, key := range keys {
		val := m[key]
		switch key {
		case "$and":
			subMaps, err := extractSubFilterSlice(val, "$and")
			if err != nil {
				return nil, err
			}
			for _, sub := range subMaps {
				subClauses, err := translateFilterMap(sub)
				if err != nil {
					return nil, err
				}
				clauses = append(clauses, subClauses...)
			}
			continue
		case "$or":
			subMaps, err := extractSubFilterSlice(val, "$or")
			if err != nil {
				return nil, err
			}
			var branches []string
			var args []interface{}
			for _, sub := range subMaps {
				subClauses, err := translateFilterMap(sub)
				if err != nil {
					return nil, err
				}
				if len(subClauses) == 0 {
					continue
				}
				parts := make([]string, 0, len(subClauses))
				for _, sc := range subClauses {
					parts = append(parts, sc.query)
					args = append(args, sc.args...)
				}
				branches = append(branches, "("+strings.Join(parts, " AND ")+")")
			}
			if len(branches) > 0 {
				clauses = append(clauses, whereClause{
					query: "(" + strings.Join(branches, " OR ") + ")",
					args:  args,
				})
			}
			continue
		}

		quotedCol, err := normalizeColumnName(key)
		if err != nil {
			return nil, err
		}

		if val == nil {
			clauses = append(clauses, whereClause{query: quotedCol + " IS NULL"})
			continue
		}

		if opMap, ok := val.(map[string]interface{}); ok {
			opClauses, err := translateOperatorMap(quotedCol, opMap)
			if err != nil {
				return nil, err
			}
			clauses = append(clauses, opClauses...)
			continue
		}

		if isSliceValue(val) {
			clauses = append(clauses, whereClause{
				query: quotedCol + " IN ?",
				args:  []interface{}{val},
			})
			continue
		}

		clauses = append(clauses, whereClause{
			query: quotedCol + " = ?",
			args:  []interface{}{val},
		})
	}
	return clauses, nil
}

func translateOperatorMap(quotedCol string, opMap map[string]interface{}) ([]whereClause, error) {
	ops := make([]string, 0, len(opMap))
	for op := range opMap {
		ops = append(ops, op)
	}
	sort.Strings(ops)

	var clauses []whereClause
	for _, op := range ops {
		v := opMap[op]
		switch op {
		case "$eq":
			if v == nil {
				clauses = append(clauses, whereClause{query: quotedCol + " IS NULL"})
			} else {
				clauses = append(clauses, whereClause{query: quotedCol + " = ?", args: []interface{}{v}})
			}
		case "$ne":
			if v == nil {
				clauses = append(clauses, whereClause{query: quotedCol + " IS NOT NULL"})
			} else {
				clauses = append(clauses, whereClause{query: quotedCol + " != ?", args: []interface{}{v}})
			}
		case "$gt":
			clauses = append(clauses, whereClause{query: quotedCol + " > ?", args: []interface{}{v}})
		case "$gte":
			clauses = append(clauses, whereClause{query: quotedCol + " >= ?", args: []interface{}{v}})
		case "$lt":
			clauses = append(clauses, whereClause{query: quotedCol + " < ?", args: []interface{}{v}})
		case "$lte":
			clauses = append(clauses, whereClause{query: quotedCol + " <= ?", args: []interface{}{v}})
		case "$in":
			clauses = append(clauses, whereClause{query: quotedCol + " IN ?", args: []interface{}{v}})
		case "$nin":
			clauses = append(clauses, whereClause{query: quotedCol + " NOT IN ?", args: []interface{}{v}})
		case "$like":
			clauses = append(clauses, whereClause{query: quotedCol + " LIKE ?", args: []interface{}{v}})
		case "$ilike":
			clauses = append(clauses, whereClause{query: quotedCol + " ILIKE ?", args: []interface{}{v}})
		case "$regex":
			clauses = append(clauses, whereClause{query: quotedCol + " ~ ?", args: []interface{}{v}})
		default:
			return nil, fmt.Errorf("unsupported filter operator %q", op)
		}
	}
	return clauses, nil
}

func extractSubFilterSlice(val interface{}, op string) ([]map[string]interface{}, error) {
	switch s := val.(type) {
	case []map[string]interface{}:
		return s, nil
	case []interface{}:
		out := make([]map[string]interface{}, 0, len(s))
		for i, item := range s {
			m, ok := item.(map[string]interface{})
			if !ok {
				return nil, fmt.Errorf("%s[%d] must be an object, got %T", op, i, item)
			}
			out = append(out, m)
		}
		return out, nil
	default:
		return nil, fmt.Errorf("%s must be an array of objects, got %T", op, val)
	}
}

func isSliceValue(val interface{}) bool {
	if _, isBytes := val.([]byte); isBytes {
		return false
	}
	return reflect.TypeOf(val).Kind() == reflect.Slice
}

func applyWhereClauses(tx *gorm.DB, clauses []whereClause) *gorm.DB {
	for _, c := range clauses {
		tx = tx.Where(c.query, c.args...)
	}
	return tx
}

func applyOrderClauses(tx *gorm.DB, orders []string) *gorm.DB {
	for _, o := range orders {
		tx = tx.Order(o)
	}
	return tx
}
