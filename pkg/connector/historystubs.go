package connector

import (
	"cmp"
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waWeb"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/event"

	"go.mau.fi/mautrix-whatsapp/pkg/waid"
)

// historyStub is a system message of a history sync: a message that WhatsApp replaced, or a change to
// the chat. Live, the bridge bridges the changes to the room state or as events of their own.
type historyStub struct {
	ctx    context.Context
	wa     *WhatsAppClient
	actor  types.JID
	params []string
}

// historyStubs are the texts that WhatsApp shows for the system messages that the bridge shows. It
// leaves out changes of security codes and phone numbers in direct chats, which would make rooms of
// chats that have nothing else.
var historyStubs = map[waWeb.WebMessageInfo_StubType]func(s *historyStub) string{
	waWeb.WebMessageInfo_REVOKE:       func(s *historyStub) string { return "This message was deleted." },
	waWeb.WebMessageInfo_ADMIN_REVOKE: func(s *historyStub) string { return "This message was deleted by an admin." },
	waWeb.WebMessageInfo_CIPHERTEXT:   func(s *historyStub) string { return "This message couldn't be decrypted." },
	waWeb.WebMessageInfo_VIEWED_ONCE:  func(s *historyStub) string { return "View-once media is no longer available." },
	waWeb.WebMessageInfo_GROUP_CREATE: func(s *historyStub) string {
		if s.param() == "" {
			return s.name() + " created the group"
		}
		return fmt.Sprintf("%s created the group \"%s\"", s.name(), s.param())
	},
	waWeb.WebMessageInfo_GROUP_CHANGE_SUBJECT: func(s *historyStub) string {
		return fmt.Sprintf("%s changed the group name to \"%s\"", s.name(), s.param())
	},
	waWeb.WebMessageInfo_GROUP_CHANGE_ICON:        func(s *historyStub) string { return s.name() + " changed the group icon" },
	waWeb.WebMessageInfo_GROUP_CHANGE_INVITE_LINK: func(s *historyStub) string { return s.name() + " reset the group invite link" },
	waWeb.WebMessageInfo_GROUP_CHANGE_DESCRIPTION: func(s *historyStub) string {
		if s.param() == "" {
			return s.name() + " changed the group description"
		}
		return fmt.Sprintf("%s changed the group description to \"%s\"", s.name(), s.param())
	},
	waWeb.WebMessageInfo_GROUP_CHANGE_RESTRICT: func(s *historyStub) string {
		return fmt.Sprintf("%s changed the group settings to allow %s to edit the group info", s.name(), s.onlyAdmins())
	},
	waWeb.WebMessageInfo_GROUP_CHANGE_ANNOUNCE: func(s *historyStub) string {
		return fmt.Sprintf("%s changed the group settings to allow %s to send messages", s.name(), s.onlyAdmins())
	},
	waWeb.WebMessageInfo_GROUP_MEMBER_ADD_MODE: func(s *historyStub) string {
		adders := "only admins"
		if s.param() == "all_member_add" {
			adders = "all members"
		}
		return fmt.Sprintf("%s changed the group settings to allow %s to add members", s.name(), adders)
	},
	waWeb.WebMessageInfo_GROUP_MEMBERSHIP_JOIN_APPROVAL_MODE: func(s *historyStub) string {
		state := "off"
		if s.param() == "on" {
			state = "on"
		}
		return fmt.Sprintf("%s turned %s admin approval to join the group", s.name(), state)
	},
	waWeb.WebMessageInfo_GROUP_PARTICIPANT_ADD:    func(s *historyStub) string { return fmt.Sprintf("%s added %s", s.name(), s.users()) },
	waWeb.WebMessageInfo_GROUP_PARTICIPANT_REMOVE: func(s *historyStub) string { return fmt.Sprintf("%s removed %s", s.name(), s.users()) },
	waWeb.WebMessageInfo_GROUP_PARTICIPANT_LEAVE:  func(s *historyStub) string { return s.users() + " left" },
	waWeb.WebMessageInfo_GROUP_PARTICIPANT_PROMOTE: func(s *historyStub) string {
		return fmt.Sprintf("%s made %s an admin", s.name(), s.users())
	},
	waWeb.WebMessageInfo_GROUP_PARTICIPANT_DEMOTE: func(s *historyStub) string {
		return fmt.Sprintf("%s dismissed %s as admin", s.name(), s.users())
	},
	waWeb.WebMessageInfo_GROUP_PARTICIPANT_INVITE: func(s *historyStub) string {
		return s.users() + " joined using the group's invite link"
	},
	waWeb.WebMessageInfo_GROUP_PARTICIPANT_ACCEPT:           func(s *historyStub) string { return s.users() + " joined the group" },
	waWeb.WebMessageInfo_GROUP_PARTICIPANT_ADD_REQUEST_JOIN: func(s *historyStub) string { return s.users() + " joined the group" },
	waWeb.WebMessageInfo_GROUP_MEMBERSHIP_JOIN_APPROVAL_REQUEST: func(s *historyStub) string {
		return s.name() + " requested to join the group"
	},
	waWeb.WebMessageInfo_GROUP_MEMBERSHIP_JOIN_APPROVAL_REQUEST_NON_ADMIN_ADD: func(s *historyStub) string {
		return s.name() + " requested to join the group"
	},
	waWeb.WebMessageInfo_GROUP_PARTICIPANT_CHANGE_NUMBER: func(s *historyStub) string { return s.name() + " changed their phone number" },
	waWeb.WebMessageInfo_GROUP_DELETE:                    func(s *historyStub) string { return "This group was deleted" },
	waWeb.WebMessageInfo_CHANGE_EPHEMERAL_SETTING: func(s *historyStub) string {
		seconds, err := strconv.ParseUint(s.param(), 10, 32)
		if err != nil {
			return "Changed the disappearing message timer"
		}
		return bridgev2.DisappearingMessageNotice(time.Duration(seconds)*time.Second, false).Body
	},
	waWeb.WebMessageInfo_PINNED_MESSAGE_IN_CHAT:        func(s *historyStub) string { return "Pinned a message" },
	waWeb.WebMessageInfo_EVENT_UPDATED:                 func(s *historyStub) string { return s.name() + " updated the event" },
	waWeb.WebMessageInfo_EVENT_CANCELED:                func(s *historyStub) string { return s.name() + " canceled the event" },
	waWeb.WebMessageInfo_CALL_MISSED_VOICE:             func(s *historyStub) string { return "Missed voice call" },
	waWeb.WebMessageInfo_CALL_MISSED_VIDEO:             func(s *historyStub) string { return "Missed video call" },
	waWeb.WebMessageInfo_CALL_MISSED_GROUP_VOICE:       func(s *historyStub) string { return "Missed group voice call" },
	waWeb.WebMessageInfo_CALL_MISSED_GROUP_VIDEO:       func(s *historyStub) string { return "Missed group video call" },
	waWeb.WebMessageInfo_SILENCED_UNKNOWN_CALLER_AUDIO: func(s *historyStub) string { return "Silenced voice call from an unknown caller" },
	waWeb.WebMessageInfo_SILENCED_UNKNOWN_CALLER_VIDEO: func(s *historyStub) string { return "Silenced video call from an unknown caller" },
}

// isHistoryStub tells whether a message of a history sync is a system message that the bridge shows.
func isHistoryStub(msg *waWeb.WebMessageInfo) bool {
	return msg.GetMessage() == nil && historyStubs[msg.GetMessageStubType()] != nil
}

// parseHistoryMessage parses a message of a history sync. The phone stores system messages as the
// user's own, with the user who made the change as the participant, which ParseWebMessage ignores in
// the user's own messages.
func (wa *WhatsAppClient) parseHistoryMessage(cli *whatsmeow.Client, chat types.JID, msg *waWeb.WebMessageInfo) (*events.Message, error) {
	evt, err := cli.ParseWebMessage(chat, msg)
	if err != nil || !isHistoryStub(msg) || msg.GetParticipant() == "" {
		return evt, err
	}
	evt.Info.Sender, err = types.ParseJID(msg.GetParticipant())
	evt.Info.IsFromMe = wa.IsOwnJID(evt.Info.Sender)
	return evt, err
}

// convertHistoryStub converts a system message of a history sync to a notice, or returns nil if it
// isn't one.
func (wa *WhatsAppClient) convertHistoryStub(ctx context.Context, info *types.MessageInfo, msg *waWeb.WebMessageInfo) *bridgev2.ConvertedMessage {
	if !isHistoryStub(msg) {
		return nil
	}
	stub := &historyStub{ctx: ctx, wa: wa, actor: info.Sender, params: msg.GetMessageStubParameters()}
	return &bridgev2.ConvertedMessage{Parts: []*bridgev2.ConvertedMessagePart{{
		Type:    event.EventMessage,
		Content: &event.MessageEventContent{MsgType: event.MsgNotice, Body: historyStubs[msg.GetMessageStubType()](stub)},
	}}}
}

func (s *historyStub) param() string {
	if len(s.params) == 0 {
		return ""
	}
	return s.params[0]
}

func (s *historyStub) onlyAdmins() string {
	if s.param() == "on" {
		return "only admins"
	}
	return "all members"
}

// name returns the name of the user who made the change.
func (s *historyStub) name() string {
	return s.wa.historyName(s.ctx, s.actor)
}

// users returns the names of the users that the change is about, or of the user who made it if it
// doesn't say.
func (s *historyStub) users() string {
	if len(s.params) == 0 {
		return s.name()
	}
	names := make([]string, len(s.params))
	for i, param := range s.params {
		names[i] = param
		if jid, err := types.ParseJID(param); err == nil && jid.User != "" {
			names[i] = s.wa.historyName(s.ctx, jid)
		}
	}
	return strings.Join(names, ", ")
}

// historyName returns the name of a WhatsApp user as the bridge shows it.
func (wa *WhatsAppClient) historyName(ctx context.Context, jid types.JID) string {
	ghost, err := wa.Main.Bridge.GetGhostByID(ctx, waid.MakeUserID(wa.maybeConvertJIDToLID(ctx, jid.ToNonAD())))
	if err != nil {
		zerolog.Ctx(ctx).Err(err).Stringer("jid", jid).Msg("Failed to get ghost for a name in the history")
		return jid.User
	}
	ghost.UpdateInfoIfNecessary(ctx, wa.UserLogin, bridgev2.RemoteEventMessage)
	return cmp.Or(ghost.Name, jid.User)
}
