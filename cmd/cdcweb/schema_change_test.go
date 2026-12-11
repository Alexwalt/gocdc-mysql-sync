package main

import (
	"encoding/json"
	"image/png"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"testing"
)

const proposalSource = "CREATE TABLE `items` (\n" +
	"  `id` int NOT NULL,\n" +
	"  `category_id` int DEFAULT NULL,\n" +
	"  `memo` varchar(40) DEFAULT 'left,right',\n" +
	"  PRIMARY KEY (`id`),\n" +
	"  KEY `idx_category` (`category_id`),\n" +
	"  KEY `idx_memo` (`memo`),\n" +
	"  CONSTRAINT `fk_category` FOREIGN KEY (`category_id`) REFERENCES `categories` (`id`)\n" +
	") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4"

const proposalTarget = "CREATE TABLE `items` (\n" +
	"  `id` int NOT NULL,\n" +
	"  `memo` varchar(20) DEFAULT NULL,\n" +
	"  `local` int DEFAULT NULL,\n" +
	"  PRIMARY KEY (`id`),\n" +
	"  KEY `idx_memo` (`memo`(10))\n" +
	") ENGINE=InnoDB AUTO_INCREMENT=33 DEFAULT CHARSET=utf8mb4"

func TestSchemaComparisonIgnoresRedundantColumnCharset(t *testing.T) {
	options := ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci"
	source := "CREATE TABLE `items` (\n" +
		"  `case_name` varchar(64) COLLATE utf8mb4_general_ci NOT NULL,\n" +
		"  `c_char` char(10) COLLATE utf8mb4_general_ci DEFAULT NULL,\n" +
		"  `c_varchar` varchar(255) COLLATE utf8mb4_general_ci DEFAULT NULL,\n" +
		"  `c_tinytext` tinytext COLLATE utf8mb4_general_ci,\n" +
		"  `c_text` text COLLATE utf8mb4_general_ci,\n" +
		"  `c_mediumtext` mediumtext COLLATE utf8mb4_general_ci,\n" +
		"  `c_enum` enum('pending','paid,shipped','can''t') COLLATE utf8mb4_general_ci DEFAULT NULL,\n" +
		"  `c_set` set('red','green') COLLATE utf8mb4_general_ci DEFAULT NULL\n" +
		options
	target := strings.ReplaceAll(strings.TrimSuffix(source, options), " COLLATE utf8mb4_general_ci",
		" CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci") + options
	rows := []comparisonRow{{Table: "items", Source: source, Target: target}}
	normalizeSchemaComparisons(rows)
	if !rows[0].Equal || len(suggestSchemaChange("stage", rows[0]).SQL) != 0 {
		t.Fatalf("equivalent columns still require changes: %+v", rows[0])
	}
	if rows[0].Source != source || rows[0].Target != target {
		t.Fatal("comparison did not preserve the original DDL")
	}

	rows[0].Source = strings.Replace(source, "  `case_name`", "  `probe` int DEFAULT NULL,\n  `case_name`", 1)
	rows[0].Equal = false
	normalizeSchemaComparisons(rows)
	reasons := comparisonReasons("schema", rows[0], 12)
	wantSQL := []string{"ALTER TABLE `stage`.`items` ADD COLUMN `probe` int DEFAULT NULL FIRST;"}
	if rows[0].Equal || !slices.Equal(reasons, []string{"仅源端有列 probe"}) ||
		!slices.Equal(suggestSchemaChange("stage", rows[0]).SQL, wantSQL) {
		t.Fatalf("real change lost or joined by false changes: %+v, %v", rows[0], reasons)
	}
}

func TestSchemaComparisonRetainsRealColumnDifferences(t *testing.T) {
	for _, pair := range [][2]string{
		{"`c` varchar(10) COLLATE utf8mb4_bin", "`c` varchar(10) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci"},
		{"`c` varchar(10) COLLATE latin1_bin", "`c` varchar(10) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci"},
		{"`c` varchar(10) COLLATE utf8mb4_bin DEFAULT NULL", "`c` varchar(10) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin DEFAULT ''"},
		{"`c` varchar(50) COMMENT 'COLLATE utf8mb4_bin'", "`c` varchar(50) COMMENT 'CHARACTER SET utf8mb4 COLLATE utf8mb4_bin'"},
		{"`c` enum('COLLATE utf8mb4_bin')", "`c` enum('CHARACTER SET utf8mb4 COLLATE utf8mb4_bin')"},
	} {
		if comparableColumnDefinition(pair[0]) == comparableColumnDefinition(pair[1]) {
			t.Errorf("real difference treated as equivalent: %q and %q", pair[0], pair[1])
		}
	}
	source := "CREATE TABLE `items` (\n  `c` varchar(10) COMMENT 'first line\n" +
		"  `note` text COLLATE utf8mb4_general_ci\nlast line'\n) ENGINE=InnoDB"
	target := strings.Replace(source, " COLLATE utf8mb4_general_ci", " CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci", 1)
	rows := []comparisonRow{{Table: "items", Source: source, Target: target}}
	normalizeSchemaComparisons(rows)
	if rows[0].Equal || len(suggestSchemaChange("stage", rows[0]).SQL) != 0 {
		t.Fatal("a multiline comment was treated as a column definition")
	}
}

func TestSchemaChangeProposal(t *testing.T) {
	result := suggestSchemaChange("stage", comparisonRow{Table: "items", Source: proposalSource, Target: proposalTarget})
	want := []string{
		"ALTER TABLE `stage`.`items` ADD COLUMN `category_id` int DEFAULT NULL AFTER `id`;",
		"ALTER TABLE `stage`.`items` MODIFY COLUMN `memo` varchar(40) DEFAULT 'left,right';",
		"ALTER TABLE `stage`.`items` ADD KEY `idx_category` (`category_id`);",
		"ALTER TABLE `stage`.`items` DROP INDEX `idx_memo`, ADD KEY `idx_memo` (`memo`);",
		"ALTER TABLE `stage`.`items` ADD CONSTRAINT `fk_category` FOREIGN KEY (`category_id`) REFERENCES `categories` (`id`);",
	}
	if !slices.Equal(result.SQL, want) || !slices.Equal(result.Notes, []string{"仅目标端存在 列 `local`，请确认保留或单独处理。"}) {
		t.Fatalf("unexpected proposal: %+v", result)
	}
}

func TestSchemaChangeMissingOrUnreadableTarget(t *testing.T) {
	row := comparisonRow{Table: "items", Source: proposalSource, Error: true}
	if result := suggestSchemaChange("stage", row); len(result.SQL) != 0 || len(result.Notes) == 0 {
		t.Fatalf("read failure should not produce a CREATE: %+v", result)
	}
	row.TargetMissing = true
	want := strings.Replace(proposalSource, "`items`", "`stage`.`items`", 1) + ";"
	if result := suggestSchemaChange("stage", row); !slices.Equal(result.SQL, []string{want}) {
		t.Fatalf("missing table proposal: %+v", result)
	}
	if summary := summarizeComparison("schema", []comparisonRow{row}); summary.Different != 1 || summary.Errors != 0 {
		t.Fatalf("missing table misclassified: %+v", summary)
	}
}

func TestSchemaChangeComparisonDetailUsesSavedDefinitions(t *testing.T) {
	root := t.TempDir()
	run := comparisonRun{ID: "job-00000000000000000001", Schema: "stage", Kind: "schema", State: "completed"}
	m := &jobRunner{root: root, comparisons: map[string]comparisonRun{run.ID: run}}
	if err := os.MkdirAll(m.reportsDirectory(), 0700); err != nil {
		t.Fatal(err)
	}
	rows := []comparisonRow{
		{Table: "items", Source: proposalSource, Target: proposalTarget},
		{Table: "same", Equal: true},
		{
			Table:  "charset_only",
			Source: "CREATE TABLE `charset_only` (\n  `value` text COLLATE utf8mb4_general_ci\n) ENGINE=InnoDB",
			Target: "CREATE TABLE `charset_only` (\n  `value` text CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci\n) ENGINE=InnoDB",
		},
	}
	if err := m.saveComparisonRows(run.ID, rows); err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest("GET", "/comparisons/"+run.ID, nil)
	req.SetPathValue("id", run.ID)
	w := httptest.NewRecorder()
	m.comparisonDetail(w, req)
	var result struct {
		Rows    []comparisonRow    `json:"rows"`
		Summary *comparisonSummary `json:"summary"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	if w.Code != 200 || len(result.Rows) != 3 || result.Rows[0].Change == nil ||
		len(result.Rows[0].Change.SQL) != 5 || result.Rows[1].Change != nil ||
		!result.Rows[2].Equal || result.Rows[2].Change != nil ||
		result.Summary == nil || result.Summary.Different != 1 || result.Summary.Equal != 2 {
		t.Fatalf("unexpected response: %s", w.Body)
	}
	stored, err := m.readComparisonRows(run.ID)
	if err != nil || stored[0].Change != nil || stored[2].Equal {
		t.Fatalf("read-only API modified the saved report: %v, %v", stored, err)
	}
}

func TestWebFavicon(t *testing.T) {
	h := newServer(nil, nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/", nil))
	if !strings.Contains(w.Body.String(), `rel="icon" type="image/png" sizes="32x32" href="/gocdc-icon.png"`) ||
		strings.Count(w.Body.String(), `class="mark" src="/gocdc-icon.png"`) != 2 ||
		!strings.Contains(w.Header().Get("Content-Security-Policy"), "img-src 'self'") {
		t.Fatal("home page does not use the same icon in the favicon, login and sidebar")
	}
	w = httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/gocdc-icon.png", nil))
	icon, err := png.Decode(w.Body)
	if w.Code != 200 || w.Header().Get("Content-Type") != "image/png" || err != nil ||
		icon.Bounds().Dx() != 32 || icon.Bounds().Dy() != 32 {
		t.Fatalf("unable to load favicon: status %d, error %v", w.Code, err)
	}
}
