package openaivideo

import (
	"encoding/json"
	"fmt"
	"net/http"

	"github.com/MoeForge/moego/ojson"
)

// WriteStream emits a buffered Responses event sequence. Internal tool turns
// and their partial arguments never leak through to the client. In particular,
// added/done items and the terminal response must use identical call IDs.
func WriteStream(w http.ResponseWriter, payload []byte) error {
	final := ojson.ParseBytes(payload)
	created := ojson.NewDoc(payload)
	if err := setAll(created, "status", "in_progress", "output", []any{}, "usage", nil, "completed_at", nil); err != nil {
		return err
	}
	w.Header().Del("Content-Length")
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-Accel-Buffering", "no")
	seq := 0
	emit := func(kind string, fields object) error {
		fields["type"], fields["sequence_number"] = kind, seq
		seq++
		data, err := json.Marshal(fields)
		if err != nil {
			return err
		}
		_, err = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", kind, data)
		return err
	}
	if err := emit("response.created", object{"response": json.RawMessage(created.Bytes())}); err != nil {
		return err
	}
	for i, item := range final.Get("output").Array() {
		added := ojson.NewDocString(item.Raw)
		if item.Get("status").Exists() {
			if err := added.Set("status", "in_progress"); err != nil {
				return err
			}
		}
		if item.Get("type").String() == "message" {
			if err := added.SetRaw("content", "[]"); err != nil {
				return err
			}
		}
		if item.Get("type").String() == "function_call" {
			if err := added.Set("arguments", ""); err != nil {
				return err
			}
		}
		if err := emit("response.output_item.added", object{"output_index": i, "item": json.RawMessage(added.Bytes())}); err != nil {
			return err
		}
		if item.Get("type").String() == "function_call" {
			args := item.Get("arguments").String()
			if err := emit("response.function_call_arguments.delta", object{"item_id": item.Get("id").String(), "output_index": i, "delta": args}); err != nil {
				return err
			}
			if err := emit("response.function_call_arguments.done", object{"item_id": item.Get("id").String(), "output_index": i, "name": item.Get("name").String(), "arguments": args}); err != nil {
				return err
			}
		}
		for j, part := range item.Get("content").Array() {
			fields := object{"item_id": item.Get("id").String(), "output_index": i, "content_index": j}
			kind := part.Get("type").String()
			if kind == "output_text" || kind == "refusal" {
				key := "text"
				if kind == "refusal" {
					key = "refusal"
				}
				empty := ojson.NewDocString(part.Raw)
				if err := empty.Set(key, ""); err != nil {
					return err
				}
				fields["part"] = json.RawMessage(empty.Bytes())
				if err := emit("response.content_part.added", fields); err != nil {
					return err
				}
				delete(fields, "part")
				fields["delta"] = part.Get(key).String()
				if kind == "output_text" {
					fields["logprobs"] = []any{}
				}
				if err := emit("response."+kind+".delta", fields); err != nil {
					return err
				}
				delete(fields, "delta")
				fields[key] = part.Get(key).String()
				if err := emit("response."+kind+".done", fields); err != nil {
					return err
				}
				delete(fields, key)
				delete(fields, "logprobs")
			}
			fields["part"] = json.RawMessage(part.Raw)
			if err := emit("response.content_part.done", fields); err != nil {
				return err
			}
		}
		if err := emit("response.output_item.done", object{"output_index": i, "item": json.RawMessage(item.Raw)}); err != nil {
			return err
		}
	}
	terminal := "response.completed"
	if final.Get("status").String() == "incomplete" {
		terminal = "response.incomplete"
	}
	if err := emit(terminal, object{"response": json.RawMessage(payload)}); err != nil {
		return err
	}
	if f, ok := w.(http.Flusher); ok {
		f.Flush()
	}
	return nil
}
