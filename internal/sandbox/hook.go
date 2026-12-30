package sandbox

import _ "embed"

//go:embed files.py
var script string

func BeforeRun() string { return "#!/bin/sh\nset -eu\nexec python3 -I - <<'PY'\n" + script + "\nPY\n" }

type File struct {
	Message int64 `json:"message_id"`
	ID      int64 `json:"file_id"`
}
type Manifest struct {
	Portal   string `json:"portal"`
	Bot      int64  `json:"bot_id"`
	Batch    string `json:"batch"`
	MaxFile  int64  `json:"max_file"`
	MaxBatch int64  `json:"max_batch"`
	Files    []File `json:"files"`
}

func (m Manifest) Path() string {
	if len(m.Files) == 0 {
		return ""
	}
	return ".orpheus/bitrix24/" + m.Batch + "/manifest.json"
}
