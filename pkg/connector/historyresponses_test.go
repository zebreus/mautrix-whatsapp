package connector

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/util/ptr"
	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waWeb"
	"go.mau.fi/whatsmeow/types"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/bridgeconfig"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/simplevent"
)

func TestHistorySyncResponses(t *testing.T) {
	own := types.NewJID("491", types.DefaultUserServer)
	ownLID := types.NewJID("1", types.HiddenUserServer)
	bob := types.NewJID("492", types.DefaultUserServer)
	carol := types.NewJID("493", types.DefaultUserServer)
	chat := types.NewJID("123", types.GroupServer)
	wa := &WhatsAppClient{
		Main:      &WhatsAppConnector{Bridge: &bridgev2.Bridge{Config: &bridgeconfig.BridgeConfig{}}},
		UserLogin: &bridgev2.UserLogin{Log: zerolog.Nop()},
		JID:       own,
		LID:       ownLID,
	}
	portal := &bridgev2.Portal{Portal: &database.Portal{PortalKey: networkid.PortalKey{ID: "chat"}}}
	r := newHistorySyncResponses(wa, portal)
	vote := &waE2E.PollVoteMessage{SelectedOptions: [][]byte{{1}}}
	r.add(context.Background(), &types.MessageInfo{MessageSource: types.MessageSource{Chat: chat}}, "poll", &waWeb.WebMessageInfo{
		PollUpdates: []*waWeb.PollUpdate{
			{PollUpdateMessageKey: &waCommon.MessageKey{FromMe: ptr.Ptr(true), ID: ptr.Ptr("V1")}, Vote: vote, SenderTimestampMS: ptr.Ptr[int64](2000)},
			{PollUpdateMessageKey: &waCommon.MessageKey{Participant: ptr.Ptr(bob.String()), ID: ptr.Ptr("V2")}, Vote: vote, SenderTimestampMS: ptr.Ptr[int64](1000)},
		},
		EventResponses: []*waWeb.EventResponse{
			{
				EventResponseMessageKey: &waCommon.MessageKey{Participant: ptr.Ptr(carol.String()), ID: ptr.Ptr("R1")},
				TimestampMS:             ptr.Ptr[int64](1500),
				EventResponseMessage: &waE2E.EventResponseMessage{
					Response:        waE2E.EventResponseMessage_GOING.Enum(),
					ExtraGuestCount: ptr.Ptr[int32](2),
				},
			},
			{
				EventResponseMessageKey: &waCommon.MessageKey{Participant: ptr.Ptr(bob.String()), ID: ptr.Ptr("R2")},
				EventResponseMessage:    &waE2E.EventResponseMessage{Response: waE2E.EventResponseMessage_UNKNOWN.Enum()},
			},
		},
	})

	type response struct {
		id     networkid.MessageID
		sender networkid.UserID
		fromMe bool
		ms     int64
		data   any
	}
	var got []response
	for _, evt := range r.events {
		var id networkid.MessageID
		var data any
		switch evt := evt.(type) {
		case *simplevent.Message[*waE2E.PollVoteMessage]:
			id, data = evt.ID, evt.Data
		case *simplevent.PreConvertedMessage:
			id, data = evt.ID, []any{evt.Data.ReplyTo.MessageID, evt.Data.Parts[0].Content.Body}
		}
		if evt.GetPortalKey() != portal.PortalKey {
			t.Errorf("portal key %v", evt.GetPortalKey())
		}
		got = append(got, response{id, evt.GetSender().Sender, evt.GetSender().IsFromMe, evt.GetTimestamp().UnixMilli(), data})
	}
	want := []response{
		{"123@g.us:1@lid:V1", "lid-1", true, 2000, vote},
		{"123@g.us:492@s.whatsapp.net:V2", "492", false, 1000, vote},
		{"123@g.us:493@s.whatsapp.net:R1", "493", false, 1500, []any{networkid.MessageID("poll"), "Going (+2)"}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got  %+v\nwant %+v", got, want)
	}
}

func TestHistorySyncReceipts(t *testing.T) {
	own := types.NewJID("491", types.DefaultUserServer)
	bob := types.NewJID("492", types.DefaultUserServer)
	carol := types.NewJID("493", types.DefaultUserServer)
	wa := &WhatsAppClient{
		Main:      &WhatsAppConnector{Bridge: &bridgev2.Bridge{Config: &bridgeconfig.BridgeConfig{}}},
		UserLogin: &bridgev2.UserLogin{Log: zerolog.Nop()},
		JID:       own,
		LID:       types.NewJID("1", types.HiddenUserServer),
	}
	portal := &bridgev2.Portal{Portal: &database.Portal{PortalKey: networkid.PortalKey{ID: "chat"}}}
	ownMessage := func(chat types.JID, seconds int64) *types.MessageInfo {
		return &types.MessageInfo{
			MessageSource: types.MessageSource{Chat: chat, IsFromMe: true, IsGroup: chat.Server == types.GroupServer},
			Timestamp:     time.Unix(seconds, 0),
		}
	}
	read := func(user types.JID, seconds int64) *waWeb.UserReceipt {
		return &waWeb.UserReceipt{UserJID: ptr.Ptr(user.String()), ReadTimestamp: ptr.Ptr(seconds)}
	}

	group := types.NewJID("123", types.GroupServer)
	r := newHistorySyncResponses(wa, portal)
	// Newest first, like history syncs.
	r.add(context.Background(), ownMessage(group, 200), "M2", &waWeb.WebMessageInfo{UserReceipt: []*waWeb.UserReceipt{
		{UserJID: ptr.Ptr(bob.String()), PlayedTimestamp: ptr.Ptr[int64](250)},
		{UserJID: ptr.Ptr(carol.String()), ReceiptTimestamp: ptr.Ptr[int64](210)},
		read(own, 205),
	}})
	r.add(context.Background(), ownMessage(group, 100), "M1", &waWeb.WebMessageInfo{UserReceipt: []*waWeb.UserReceipt{read(bob, 150)}})
	r.add(context.Background(), ownMessage(group, 50), "M0", &waWeb.WebMessageInfo{UserReceipt: []*waWeb.UserReceipt{read(carol, 60)}})
	incoming := ownMessage(group, 300)
	incoming.IsFromMe = false
	r.add(context.Background(), incoming, "M3", &waWeb.WebMessageInfo{UserReceipt: []*waWeb.UserReceipt{read(carol, 310)}})

	direct := newHistorySyncResponses(wa, portal)
	direct.add(context.Background(), ownMessage(bob, 400), "D1", &waWeb.WebMessageInfo{Status: waWeb.WebMessageInfo_READ.Enum()})
	direct.add(context.Background(), ownMessage(bob, 500), "D2", &waWeb.WebMessageInfo{Status: waWeb.WebMessageInfo_DELIVERY_ACK.Enum()})

	type receipt struct {
		target   networkid.MessageID
		readAt   int64
		readUpTo int64
	}
	got := func(r *historySyncResponses) map[networkid.UserID]receipt {
		receipts := make(map[networkid.UserID]receipt)
		for _, evt := range r.receipts {
			receipts[evt.Sender.Sender] = receipt{evt.Targets[0], evt.Timestamp.Unix(), evt.ReadUpTo.Unix()}
		}
		return receipts
	}
	if want := map[networkid.UserID]receipt{"492": {"M2", 250, 200}, "493": {"M0", 60, 50}}; !reflect.DeepEqual(got(r), want) {
		t.Errorf("group: got %+v, want %+v", got(r), want)
	}
	if want := map[networkid.UserID]receipt{"492": {"D1", 400, 400}}; !reflect.DeepEqual(got(direct), want) {
		t.Errorf("direct: got %+v, want %+v", got(direct), want)
	}
}
