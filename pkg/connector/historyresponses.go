package connector

import (
	"context"
	"fmt"
	"slices"
	"time"

	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waWeb"
	"go.mau.fi/whatsmeow/types"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/simplevent"
	"maunium.net/go/mautrix/event"

	"go.mau.fi/mautrix-whatsapp/pkg/waid"
)

// historySyncResponses are the responses that history sync messages carry besides reactions: votes on
// polls, answers to events and read receipts. They refer to messages by their Matrix events, which
// only exist once the backfill has sent them, so all responses are kept as live events and replayed
// through the live event handlers after the backfill.
type historySyncResponses struct {
	wa     *WhatsAppClient
	portal *bridgev2.Portal
	events []bridgev2.RemoteEventWithTimestamp
	// The receipt of each reader of own messages for the newest message that they read.
	receipts map[types.JID]*simplevent.Receipt
}

func newHistorySyncResponses(wa *WhatsAppClient, portal *bridgev2.Portal) *historySyncResponses {
	return &historySyncResponses{wa: wa, portal: portal, receipts: make(map[types.JID]*simplevent.Receipt)}
}

func (r *historySyncResponses) add(ctx context.Context, info *types.MessageInfo, msgID networkid.MessageID, msg *waWeb.WebMessageInfo) {
	for _, update := range msg.GetPollUpdates() {
		voter := r.wa.historySyncKeySender(info.Chat, update.GetPollUpdateMessageKey())
		if voter.IsEmpty() {
			continue
		}
		r.events = append(r.events, &simplevent.Message[*waE2E.PollVoteMessage]{
			EventMeta: r.meta(ctx, voter, update.GetSenderTimestampMS()),
			ID:        waid.MakeMessageID(info.Chat, voter, update.GetPollUpdateMessageKey().GetID()),
			Data:      update.GetVote(),
			ConvertMessageFunc: func(ctx context.Context, portal *bridgev2.Portal, _ bridgev2.MatrixAPI, vote *waE2E.PollVoteMessage) (*bridgev2.ConvertedMessage, error) {
				poll, err := r.wa.Main.Bridge.DB.Message.GetPartByID(ctx, portal.Receiver, msgID, "")
				if err != nil {
					return nil, fmt.Errorf("failed to get poll: %w", err)
				} else if poll == nil {
					return nil, fmt.Errorf("%w: poll not found", bridgev2.ErrIgnoringRemoteEvent)
				}
				return &bridgev2.ConvertedMessage{
					Parts: []*bridgev2.ConvertedMessagePart{r.wa.Main.MsgConv.PollVoteToMatrix(ctx, poll, vote)},
				}, nil
			},
		})
	}
	for _, response := range msg.GetEventResponses() {
		responder := r.wa.historySyncKeySender(info.Chat, response.GetEventResponseMessageKey())
		answer := eventAnswers[response.GetEventResponseMessage().GetResponse()]
		if responder.IsEmpty() || answer == "" {
			continue
		}
		if guests := response.GetEventResponseMessage().GetExtraGuestCount(); guests > 0 {
			answer = fmt.Sprintf("%s (+%d)", answer, guests)
		}
		r.events = append(r.events, &simplevent.PreConvertedMessage{
			EventMeta: r.meta(ctx, responder, response.GetTimestampMS()),
			ID:        waid.MakeMessageID(info.Chat, responder, response.GetEventResponseMessageKey().GetID()),
			Data: &bridgev2.ConvertedMessage{
				ReplyTo: &networkid.MessageOptionalPartID{MessageID: msgID},
				Parts: []*bridgev2.ConvertedMessagePart{{
					Type:    event.EventMessage,
					Content: &event.MessageEventContent{MsgType: event.MsgNotice, Body: answer},
				}},
			},
		})
	}
	for reader, readAt := range r.readers(ctx, info, msg) {
		if receipt := r.receipts[reader]; receipt == nil || receipt.ReadUpTo.Before(info.Timestamp) {
			r.receipts[reader] = &simplevent.Receipt{
				EventMeta: simplevent.EventMeta{
					Type:      bridgev2.RemoteEventReadReceipt,
					PortalKey: r.portal.PortalKey,
					Sender:    r.wa.makeEventSender(ctx, reader),
					Timestamp: readAt,
				},
				Targets:  []networkid.MessageID{msgID},
				ReadUpTo: info.Timestamp,
			}
		}
	}
}

// readers returns who read an own message, and when if the history sync says. In groups, it has a
// receipt of each member. In direct chats, it only has the message's status.
func (r *historySyncResponses) readers(ctx context.Context, info *types.MessageInfo, msg *waWeb.WebMessageInfo) map[types.JID]time.Time {
	readers := make(map[types.JID]time.Time)
	if !info.IsFromMe {
		return readers
	}
	for _, receipt := range msg.GetUserReceipt() {
		readAt := max(receipt.GetReadTimestamp(), receipt.GetPlayedTimestamp())
		if jid, err := types.ParseJID(receipt.GetUserJID()); err == nil && readAt > 0 {
			readers[r.wa.maybeConvertJIDToLID(ctx, jid.ToNonAD())] = time.Unix(readAt, 0)
		}
	}
	if !info.IsGroup && msg.GetStatus() >= waWeb.WebMessageInfo_READ {
		readers[r.wa.maybeConvertJIDToLID(ctx, info.Chat)] = info.Timestamp
	}
	for reader := range readers {
		if r.wa.IsOwnJID(reader) {
			delete(readers, reader)
		}
	}
	return readers
}

var eventAnswers = map[waE2E.EventResponseMessage_EventResponseType]string{
	waE2E.EventResponseMessage_GOING:     "Going",
	waE2E.EventResponseMessage_NOT_GOING: "Not going",
	waE2E.EventResponseMessage_MAYBE:     "Maybe",
}

func (r *historySyncResponses) meta(ctx context.Context, sender types.JID, ms int64) simplevent.EventMeta {
	return simplevent.EventMeta{
		Type:      bridgev2.RemoteEventMessage,
		PortalKey: r.portal.PortalKey,
		Sender:    r.wa.makeEventSender(ctx, sender),
		Timestamp: time.UnixMilli(ms),
	}
}

// replay hands the responses to the live event handlers in the order they happened. The backfill
// calls it after sending the messages. Without batch sending, as with Synapse, there are only
// forward backfills, which run in the portal's event loop, so nothing else happens in the chat in
// between.
func (r *historySyncResponses) replay(ctx context.Context) {
	slices.SortStableFunc(r.events, func(a, b bridgev2.RemoteEventWithTimestamp) int {
		return a.GetTimestamp().Compare(b.GetTimestamp())
	})
	for _, evt := range r.events {
		r.portal.Internal().HandleRemoteEvent(ctx, r.wa.UserLogin, evt.GetType(), evt)
	}
	for _, receipt := range r.receipts {
		r.portal.Internal().HandleRemoteEvent(ctx, r.wa.UserLogin, receipt.GetType(), receipt)
	}
}
