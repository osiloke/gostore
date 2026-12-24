package postgres

import (
	"reflect"
	"testing"
)

func TestNormalizeColumnName(t *testing.T) {
	tests := []struct {
		name    string
		input   string
		want    string
		wantErr bool
	}{
		{name: "simple column", input: "scraped_at", want: `"scraped_at"`},
		{name: "data prefix stripped", input: "data.scraped_at", want: `"scraped_at"`},
		{name: "camelCase preserved", input: "data.stateCode", want: `"stateCode"`},
		{name: "created_at", input: "created_at", want: `"created_at"`},
		{name: "reserved keyword quoted", input: "user", want: `"user"`},
		{name: "whitespace trimmed", input: "  data.status  ", want: `"status"`},
		{name: "sql injection rejected", input: "scraped_at; DROP TABLE posts", wantErr: true},
		{name: "nested dot path rejected", input: "data.a.b", wantErr: true},
		{name: "empty rejected", input: "", wantErr: true},
		{name: "leading digit rejected", input: "123bad", wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := normalizeColumnName(tc.input)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("normalizeColumnName(%q) = %q, want error", tc.input, got)
				}
				return
			}
			if err != nil {
				t.Fatalf("normalizeColumnName(%q) unexpected error: %v", tc.input, err)
			}
			if got != tc.want {
				t.Fatalf("normalizeColumnName(%q) = %q, want %q", tc.input, got, tc.want)
			}
		})
	}
}

func TestTranslateOrderBy(t *testing.T) {
	tests := []struct {
		name    string
		input   []string
		want    []string
		wantErr bool
	}{
		{
			name:  "empty slice",
			input: nil,
			want:  nil,
		},
		{
			name:  "descending with data prefix",
			input: []string{"-data.scraped_at"},
			want:  []string{`"scraped_at" DESC`},
		},
		{
			name:  "multiple mixed directions",
			input: []string{"+data.title", "-created_at"},
			want:  []string{`"title" ASC`, `"created_at" DESC`},
		},
		{
			name:  "bare field defaults to asc",
			input: []string{"id"},
			want:  []string{`"id" ASC`},
		},
		{
			name:  "skips blank entries",
			input: []string{"", "  ", "-data.modified_at"},
			want:  []string{`"modified_at" DESC`},
		},
		{
			name:    "invalid field returns error",
			input:   []string{"-data.bad;drop"},
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := translateOrderBy(tc.input)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("translateOrderBy(%v) = %v, want error", tc.input, got)
				}
				return
			}
			if err != nil {
				t.Fatalf("translateOrderBy(%v) unexpected error: %v", tc.input, err)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("translateOrderBy(%v) = %#v, want %#v", tc.input, got, tc.want)
			}
		})
	}
}

func TestTranslateFilter(t *testing.T) {
	tests := []struct {
		name    string
		input   map[string]interface{}
		want    []whereClause
		wantErr bool
	}{
		{
			name:  "nil filter",
			input: nil,
			want:  nil,
		},
		{
			name:  "empty filter",
			input: map[string]interface{}{},
			want:  nil,
		},
		{
			name: "q-wrapped equality with data prefix",
			input: map[string]interface{}{
				"q": map[string]interface{}{
					"data.status": "open",
				},
			},
			want: []whereClause{
				{query: `"status" = ?`, args: []interface{}{"open"}},
			},
		},
		{
			name: "nil value becomes IS NULL",
			input: map[string]interface{}{
				"data.deleted_at": nil,
			},
			want: []whereClause{
				{query: `"deleted_at" IS NULL`},
			},
		},
		{
			name: "comparison and null operators",
			input: map[string]interface{}{
				"data.score": map[string]interface{}{
					"$gte": 10,
					"$lt":  50,
				},
				"data.state": map[string]interface{}{
					"$ne": nil,
				},
				"data.tag": map[string]interface{}{
					"$eq": nil,
				},
			},
			want: []whereClause{
				{query: `"score" >= ?`, args: []interface{}{10}},
				{query: `"score" < ?`, args: []interface{}{50}},
				{query: `"state" IS NOT NULL`},
				{query: `"tag" IS NULL`},
			},
		},
		{
			name: "in, nin, like, ilike, regex",
			input: map[string]interface{}{
				"a": map[string]interface{}{"$in": []string{"x", "y"}},
				"b": map[string]interface{}{"$nin": []string{"z"}},
				"c": map[string]interface{}{"$like": "%foo%"},
				"d": map[string]interface{}{"$ilike": "%bar%"},
				"e": map[string]interface{}{"$regex": "^abc"},
			},
			want: []whereClause{
				{query: `"a" IN ?`, args: []interface{}{[]string{"x", "y"}}},
				{query: `"b" NOT IN ?`, args: []interface{}{[]string{"z"}}},
				{query: `"c" LIKE ?`, args: []interface{}{"%foo%"}},
				{query: `"d" ILIKE ?`, args: []interface{}{"%bar%"}},
				{query: `"e" ~ ?`, args: []interface{}{"^abc"}},
			},
		},
		{
			name: "slice value becomes IN",
			input: map[string]interface{}{
				"platform": []string{"twitter", "news"},
			},
			want: []whereClause{
				{query: `"platform" IN ?`, args: []interface{}{[]string{"twitter", "news"}}},
			},
		},
		{
			name: "$or and $and combinators",
			input: map[string]interface{}{
				"$and": []interface{}{
					map[string]interface{}{"status": "open"},
				},
				"$or": []interface{}{
					map[string]interface{}{"platform": "twitter"},
					map[string]interface{}{"platform": "news", "score": map[string]interface{}{"$gt": 5}},
				},
			},
			want: []whereClause{
				{query: `"status" = ?`, args: []interface{}{"open"}},
				{
					query: `(("platform" = ?) OR ("platform" = ? AND "score" > ?))`,
					args:  []interface{}{"twitter", "news", 5},
				},
			},
		},
		{
			name: "unknown operator returns error",
			input: map[string]interface{}{
				"score": map[string]interface{}{"$bogus": 1},
			},
			wantErr: true,
		},
		{
			name: "invalid column name returns error",
			input: map[string]interface{}{
				"status; DROP TABLE posts": "open",
			},
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := translateFilter(tc.input)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("translateFilter(%v) = %#v, want error", tc.input, got)
				}
				return
			}
			if err != nil {
				t.Fatalf("translateFilter(%v) unexpected error: %v", tc.input, err)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("translateFilter(%v) =\n%#v\nwant\n%#v", tc.input, got, tc.want)
			}
		})
	}
}
