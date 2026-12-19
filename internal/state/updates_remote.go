package state

import (
	"context"
	"fmt"

	"github.com/ProtonMail/gluon/db"
	"github.com/ProtonMail/gluon/imap"
	"github.com/ProtonMail/gluon/internal/contexts"
)

type RemoteAddMessageFlagsStateUpdate struct {
	SnapFilter
	MessageID imap.InternalMessageID
	flag      string
	modSeq    imap.ModSeq
}

// NewRemoteAddMessageFlagsStateUpdate creates an update for a flag that was added to the message by the remote. The
// mod-sequence is the one the database assigned to the change, 0 if the database did not change.
func NewRemoteAddMessageFlagsStateUpdate(messageID imap.InternalMessageID, flag string, modSeq imap.ModSeq) Update {
	return &RemoteAddMessageFlagsStateUpdate{
		SnapFilter: NewAllStateFilter(),
		MessageID:  messageID,
		flag:       flag,
		modSeq:     modSeq,
	}
}

func (u *RemoteAddMessageFlagsStateUpdate) Apply(ctx context.Context, tx db.Transaction, s *State) error {
	return s.PushResponder(ctx, tx, NewFetch(u.MessageID, imap.NewFlagSet(u.flag), contexts.IsUID(ctx), contexts.IsSilent(ctx), false, FetchFlagOpAdd, u.modSeq))
}

func (u *RemoteAddMessageFlagsStateUpdate) String() string {
	return fmt.Sprintf("RemoteAddMessageFlagsStateUpdate message = %v flag = %v", u.MessageID.ShortID(), u.flag)
}

type RemoteRemoveMessageFlagsStateUpdate struct {
	SnapFilter
	MessageID imap.InternalMessageID
	flag      string
	modSeq    imap.ModSeq
}

// NewRemoteRemoveMessageFlagsStateUpdate creates an update for a flag that was removed from the message by the remote.
// The mod-sequence is the one the database assigned to the change, 0 if the database did not change.
func NewRemoteRemoveMessageFlagsStateUpdate(messageID imap.InternalMessageID, flag string, modSeq imap.ModSeq) Update {
	return &RemoteRemoveMessageFlagsStateUpdate{
		SnapFilter: NewAllStateFilter(),
		MessageID:  messageID,
		flag:       flag,
		modSeq:     modSeq,
	}
}

func (u *RemoteRemoveMessageFlagsStateUpdate) Apply(ctx context.Context, tx db.Transaction, s *State) error {
	return s.PushResponder(ctx, tx, NewFetch(u.MessageID, imap.NewFlagSet(u.flag), contexts.IsUID(ctx), contexts.IsSilent(ctx), false, FetchFlagOpRem, u.modSeq))
}

func (u *RemoteRemoveMessageFlagsStateUpdate) String() string {
	return fmt.Sprintf("RemoteRemoveMessageFlagsStateUpdate message = %v flag = %v", u.MessageID.ShortID(), u.flag)
}

type RemoteMessageDeletedStateUpdate struct {
	MessageIDStateFilter
	remoteID imap.MessageID //nolint: unused
}
