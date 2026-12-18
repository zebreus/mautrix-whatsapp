package connector

import (
	"context"
	"testing"

	"go.mau.fi/util/exsync"
	"go.mau.fi/util/ptr"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waWeb"
	"go.mau.fi/whatsmeow/store"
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

func TestParseHistoryMessage(t *testing.T) {
	own := types.NewJID("4915100000000", types.DefaultUserServer)
	ownLID := types.NewJID("100", types.HiddenUserServer)
	other := types.NewJID("200", types.HiddenUserServer)
	wa := &WhatsAppClient{JID: own, LID: ownLID, previousOwnLIDs: exsync.NewSet[types.JID]()}
	cli := whatsmeow.NewClient(&store.Device{ID: &own}, nil)
	group := types.NewJID("120363000000000000", types.GroupServer)
	for _, test := range []struct {
		participant string
		message     *waE2E.Message
		sender      types.JID
	}{
		{other.String(), nil, other},
		{"", nil, own},
		{ownLID.String(), nil, ownLID},
		{other.String(), &waE2E.Message{Conversation: ptr.Ptr("hi")}, own},
	} {
		msg := &waWeb.WebMessageInfo{
			Key:                   &waCommon.MessageKey{RemoteJID: ptr.Ptr(group.String()), FromMe: ptr.Ptr(true), ID: ptr.Ptr("1")},
			Message:               test.message,
			MessageStubType:       waWeb.WebMessageInfo_GROUP_PARTICIPANT_ADD.Enum(),
			MessageStubParameters: []string{"300@lid"},
		}
		if test.participant != "" {
			msg.Participant = ptr.Ptr(test.participant)
		}
		evt, err := wa.parseHistoryMessage(cli, group, msg)
		if err != nil {
			t.Fatal(err)
		}
		if evt.Info.Sender != test.sender || evt.Info.IsFromMe != (test.sender != other) {
			t.Errorf("participant %q: got sender %v, from me %v", test.participant, evt.Info.Sender, evt.Info.IsFromMe)
		}
	}
}
