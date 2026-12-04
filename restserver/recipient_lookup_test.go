package main

import (
	"context"
	"errors"
	"net/http"
	"testing"

	"go.mau.fi/whatsmeow/types"
)

type directoryStub struct {
	contacts    []types.IsOnWhatsAppResponse
	info        map[types.JID]types.UserInfo
	err         error
	infoQueries []types.JID
}

func (d *directoryStub) IsOnWhatsApp(context.Context, []string) ([]types.IsOnWhatsAppResponse, error) {
	return d.contacts, nil
}

func (d *directoryStub) GetUserInfo(_ context.Context, jids []types.JID) (map[types.JID]types.UserInfo, error) {
	d.infoQueries = append(d.infoQueries, jids...)
	return d.info, d.err
}

func TestResolvePhoneDirectory(t *testing.T) {
	phone := types.NewJID("5511900001234", types.DefaultUserServer)
	alternate := types.NewJID("551100001234", types.DefaultUserServer)
	lid := types.NewJID("123456789", types.HiddenUserServer)
	for _, tc := range []struct {
		name       string
		directory  directoryStub
		want       types.JID
		wantStatus int
		wantInfo   bool
	}{
		{name: "contact discovery already confirms address", directory: directoryStub{contacts: []types.IsOnWhatsAppResponse{{IsIn: true, JID: lid}}}, want: lid},
		{name: "negative discovery but live user info confirms exact number", directory: directoryStub{contacts: []types.IsOnWhatsAppResponse{{IsIn: false, JID: phone}}, info: map[types.JID]types.UserInfo{phone: {LID: lid}}}, want: lid, wantInfo: true},
		{name: "neither lookup confirms registration", wantStatus: http.StatusUnprocessableEntity, wantInfo: true},
		{name: "record without account identifier", directory: directoryStub{info: map[types.JID]types.UserInfo{phone: {}}}, wantStatus: http.StatusUnprocessableEntity, wantInfo: true},
		{name: "different number has an identifier", directory: directoryStub{info: map[types.JID]types.UserInfo{alternate: {LID: lid}}}, wantStatus: http.StatusUnprocessableEntity, wantInfo: true},
		{name: "confirmation temporarily unavailable", directory: directoryStub{err: errors.New("lookup unavailable")}, wantStatus: http.StatusServiceUnavailable, wantInfo: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := &Manager{jidCache: make(map[string]jidCacheEntry)}
			const key = "owner|number"
			got, err := m.resolvePhone(context.Background(), &tc.directory, phone.User, key)
			if tc.wantStatus == 0 {
				if err != nil || got != tc.want {
					t.Fatalf("got %v, %v; want %v", got, err, tc.want)
				}
			} else {
				var apiErr *apiError
				if !errors.As(err, &apiErr) || apiErr.Status != tc.wantStatus {
					t.Fatalf("got %v; want status %d", err, tc.wantStatus)
				}
			}
			q := tc.directory.infoQueries
			if tc.wantInfo && (len(q) != 1 || q[0] != phone) || !tc.wantInfo && len(q) != 0 {
				t.Fatalf("unexpected user info queries %v", q)
			}
			if cached, ok := m.cachedJID(key); ok != (tc.wantStatus == 0) || cached != tc.want {
				t.Fatalf("unexpected cached address %v (%t)", cached, ok)
			}
		})
	}
}
