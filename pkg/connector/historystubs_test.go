package connector

import (
	"context"
	"testing"

	"go.mau.fi/util/ptr"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waWeb"
	"go.mau.fi/whatsmeow/types"
)

func TestConvertHistoryStub(t *testing.T) {
	wa := &WhatsAppClient{}
	info := &types.MessageInfo{}
	for _, test := range []struct {
		msg  *waWeb.WebMessageInfo
		body string
	}{
		{&waWeb.WebMessageInfo{MessageStubType: waWeb.WebMessageInfo_REVOKE.Enum()}, "This message was deleted."},
		{&waWeb.WebMessageInfo{MessageStubType: waWeb.WebMessageInfo_CALL_MISSED_VIDEO.Enum()}, "Missed video call"},
		{&waWeb.WebMessageInfo{
			MessageStubType:       waWeb.WebMessageInfo_CHANGE_EPHEMERAL_SETTING.Enum(),
			MessageStubParameters: []string{"86400"},
		}, "Set the disappearing message timer to 1 day"},
		{&waWeb.WebMessageInfo{
			MessageStubType:       waWeb.WebMessageInfo_GROUP_PARTICIPANT_LEAVE.Enum(),
			MessageStubParameters: []string{"not a JID"},
		}, "not a JID left"},
		{&waWeb.WebMessageInfo{MessageStubType: waWeb.WebMessageInfo_E2E_ENCRYPTED.Enum()}, ""},
		{&waWeb.WebMessageInfo{
			MessageStubType: waWeb.WebMessageInfo_REVOKE.Enum(),
			Message:         &waE2E.Message{Conversation: ptr.Ptr("hi")},
		}, ""},
	} {
		converted := wa.convertHistoryStub(context.Background(), info, test.msg)
		if shown := isHistoryStub(test.msg); shown != (test.body != "") {
			t.Errorf("isHistoryStub(%v) = %v", test.msg.GetMessageStubType(), shown)
		}
		if test.body == "" {
			if converted != nil {
				t.Errorf("%v converted to %v", test.msg.GetMessageStubType(), converted)
			}
		} else if body := converted.Parts[0].Content.Body; body != test.body {
			t.Errorf("%v: got %q, want %q", test.msg.GetMessageStubType(), body, test.body)
		}
	}
}
