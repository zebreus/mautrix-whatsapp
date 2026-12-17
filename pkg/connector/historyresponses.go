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

	"go.mau.fi/mautrix-whatsapp/pkg/waid"
)

// historySyncResponses are the responses that history sync messages carry besides reactions: votes on
// polls. Votes refer to their poll by its Matrix event, which only exists once the backfill has
// sent it, so they are kept as live events and replayed through the live event handlers after the
// backfill.
type historySyncResponses struct {
	wa     *WhatsAppClient
	portal *bridgev2.Portal
	events []bridgev2.RemoteEventWithTimestamp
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
}
