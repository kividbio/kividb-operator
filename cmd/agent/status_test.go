package main

import (
	"strings"
	"testing"
)

// The status carries what the operator needs to trust a master that
// restarted from its append-only file: the engine's version and its
// aof-ack-after-write. An engine without the setting reports none.
func TestStatusReportsEngineVersionAndAofAck(t *testing.T) {
	for _, tc := range []struct {
		name, version, configGet, wantAck string
	}{
		{"1.2 engine", "1.2.0-rc7", "*2\r\n" + bulk("aof-ack-after-write") + bulk("yes"), "yes"},
		{"1.2 engine, acks before the write", "1.2.0", "*2\r\n" + bulk("aof-ack-after-write") + bulk("no"), "no"},
		{"1.1 engine", "1.1.3", "*0\r\n", ""},
		{"CONFIG refused", "1.1.3", "-NOPERM this user has no permissions to run the 'config|get' command\r\n", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rr := newRespRecorder(t, func(cmd []string) string {
				switch strings.ToUpper(strings.Join(cmd, " ")) {
				case "ROLE":
					return "*3\r\n" + bulk("master") + ":100\r\n*0\r\n"
				case "INFO SERVER":
					return bulk("kividb_version:" + tc.version + "\r\nrun_id:edf3a91aa4a65b42e1c934a5f2e6cab04e3d000c\r\n")
				case "INFO PERSISTENCE":
					return bulk("aof_enabled:1\r\n")
				case "CONFIG GET AOF-ACK-AFTER-WRITE":
					return tc.configGet
				}
				return "-ERR unknown\r\n"
			})
			s := &server{cfg: agentConfig{KividbAddr: rr.ln.Addr().String()}}
			st, err := s.queryStatus()
			if err != nil {
				t.Fatal(err)
			}
			if st.EngineVersion != tc.version || st.AofAckAfterWrite != tc.wantAck || !st.AofEnabled ||
				st.RunID != "edf3a91aa4a65b42e1c934a5f2e6cab04e3d000c" {
				t.Fatalf("%+v", st)
			}
		})
	}
}

// A master reports the stream it went on from under a new ID
// (master_replid2) and where that stream ends for it
// (second_repl_offset), so that the operator can tell a master that
// resumed from its saved replication point from one that started over.
// An ID of zeros with -1, or an engine without the fields, is none.
func TestStatusReportsSecondReplID(t *testing.T) {
	const id1, id2 = "4d2a8c1f0e9b7a6d5c4b3a2918f7e6d5c4b3a291", "a1b2c3d4e5f60718293a4b5c6d7e8f9011223344"
	for _, tc := range []struct {
		name, info string
		wantID2    string
		wantSecond int64
	}{
		{"resumed under a new ID", "master_replid:" + id1 + "\r\nmaster_replid2:" + id2 + "\r\nmaster_repl_offset:1000\r\nsecond_repl_offset:1001\r\n", id2, 1001},
		{"no second ID", "master_replid:" + id1 + "\r\nmaster_replid2:0000000000000000000000000000000000000000\r\nmaster_repl_offset:1000\r\nsecond_repl_offset:-1\r\n", "", 0},
		{"engine without the fields", "master_replid:" + id1 + "\r\nmaster_repl_offset:1000\r\n", "", 0},
		{"second ID without an offset", "master_replid:" + id1 + "\r\nmaster_replid2:" + id2 + "\r\n", "", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rr := newRespRecorder(t, func(cmd []string) string {
				switch strings.ToUpper(strings.Join(cmd, " ")) {
				case "ROLE":
					return "*3\r\n" + bulk("master") + ":1000\r\n*0\r\n"
				case "INFO REPLICATION":
					return bulk("role:master\r\nconnected_slaves:0\r\n" + tc.info)
				}
				return "-ERR unknown\r\n"
			})
			s := &server{cfg: agentConfig{KividbAddr: rr.ln.Addr().String()}}
			st, err := s.queryStatus()
			if err != nil {
				t.Fatal(err)
			}
			if st.MasterReplID != id1 || st.MasterReplID2 != tc.wantID2 || st.SecondReplOffset != tc.wantSecond {
				t.Fatalf("replID=%q replID2=%q second=%d, want %q %q %d", st.MasterReplID, st.MasterReplID2, st.SecondReplOffset, id1, tc.wantID2, tc.wantSecond)
			}
		})
	}
}
