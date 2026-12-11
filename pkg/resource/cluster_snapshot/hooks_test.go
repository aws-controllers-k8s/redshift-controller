// Copyright Amazon.com Inc. or its affiliates. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"). You may
// not use this file except in compliance with the License. A copy of the
// License is located at
//
//     http://aws.amazon.com/apache2.0/
//
// or in the "license" file accompanying this file. This file is distributed
// on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either
// express or implied. See the License for the specific language governing
// permissions and limitations under the License.

package cluster_snapshot

import (
	"context"
	"io"
	"net/http"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"testing"

	ackv1alpha1 "github.com/aws-controllers-k8s/runtime/apis/core/v1alpha1"
	ackmetrics "github.com/aws-controllers-k8s/runtime/pkg/metrics"
	"github.com/aws/aws-sdk-go-v2/aws"
	svcsdk "github.com/aws/aws-sdk-go-v2/service/redshift"

	svcapitypes "github.com/aws-controllers-k8s/redshift-controller/apis/v1alpha1"
)

// fakeTransport records each request's form body and replies with a canned
// response per Action.
type fakeTransport struct {
	responses map[string]string
	calls     []url.Values
}

func (f *fakeTransport) Do(req *http.Request) (*http.Response, error) {
	body, _ := io.ReadAll(req.Body)
	form, _ := url.ParseQuery(string(body))
	f.calls = append(f.calls, form)
	return &http.Response{
		StatusCode: 200,
		Header:     http.Header{"Content-Type": []string{"text/xml"}},
		Body:       io.NopCloser(strings.NewReader(f.responses[form.Get("Action")])),
		Request:    req,
	}, nil
}

func (f *fakeTransport) actions() []string {
	var out []string
	for _, c := range f.calls {
		out = append(out, c.Get("Action"))
	}
	return out
}

func newFakeManager() (*resourceManager, *fakeTransport) {
	empty := func(action string) string {
		return `<` + action + `Response xmlns="http://redshift.amazonaws.com/doc/2012-12-01/">` +
			`<ResponseMetadata><RequestId>r</RequestId></ResponseMetadata></` + action + `Response>`
	}
	ft := &fakeTransport{responses: map[string]string{
		"CreateTags": empty("CreateTags"),
		"DeleteTags": empty("DeleteTags"),
	}}
	client := svcsdk.New(svcsdk.Options{
		Region:      "us-west-2",
		Credentials: aws.AnonymousCredentials{},
		HTTPClient:  ft,
		Retryer:     aws.NopRetryer{},
	})
	return &resourceManager{
		sdkapi:  client,
		metrics: ackmetrics.NewMetrics("redshift"),
	}, ft
}

func newSnapshot(tags ...*svcapitypes.Tag) *resource {
	ko := &svcapitypes.ClusterSnapshot{}
	ko.Spec.Identifier = aws.String("my-snapshot")
	ko.Spec.Tags = tags
	return &resource{ko: ko}
}

func TestSyncTags(t *testing.T) {
	tag := func(k, v string) *svcapitypes.Tag { return &svcapitypes.Tag{Key: aws.String(k), Value: aws.String(v)} }
	arn := ackv1alpha1.AWSResourceName("arn:aws:redshift:us-west-2:123456789012:snapshot:my-cluster/my-snapshot")
	withARN := func(r *resource) *resource {
		r.ko.Status.ACKResourceMetadata = &ackv1alpha1.ResourceMetadata{ARN: &arn}
		return r
	}

	t.Run("adds, changes and removes", func(t *testing.T) {
		rm, ft := newFakeManager()
		desired := newSnapshot(tag("keep", "1"), tag("chg", "new"), tag("add", "x"))
		latest := withARN(newSnapshot(tag("keep", "1"), tag("chg", "old"), tag("gone", "y")))
		if err := rm.syncTags(context.Background(), desired, latest); err != nil {
			t.Fatal(err)
		}
		if got := ft.actions(); !reflect.DeepEqual(got, []string{"DeleteTags", "CreateTags"}) {
			t.Fatalf("calls: %v", got)
		}
		del := ft.calls[0]
		if del.Get("ResourceName") != string(arn) || del.Get("TagKeys.TagKey.1") != "gone" || del.Get("TagKeys.TagKey.2") != "" {
			t.Fatalf("delete request: %v", del)
		}
		create := ft.calls[1]
		if create.Get("ResourceName") != string(arn) {
			t.Fatalf("create request: %v", create)
		}
		got := map[string]string{}
		for i := 1; create.Get("Tags.Tag."+strconv.Itoa(i)+".Key") != ""; i++ {
			p := "Tags.Tag." + strconv.Itoa(i)
			got[create.Get(p+".Key")] = create.Get(p + ".Value")
		}
		if !reflect.DeepEqual(got, map[string]string{"chg": "new", "add": "x"}) {
			t.Fatalf("created tags: %v", got)
		}
	})

	t.Run("add only makes no delete call", func(t *testing.T) {
		rm, ft := newFakeManager()
		if err := rm.syncTags(context.Background(), newSnapshot(tag("a", "1")), withARN(newSnapshot())); err != nil {
			t.Fatal(err)
		}
		if got := ft.actions(); !reflect.DeepEqual(got, []string{"CreateTags"}) {
			t.Fatalf("calls: %v", got)
		}
	})

	t.Run("remove only makes no create call", func(t *testing.T) {
		rm, ft := newFakeManager()
		if err := rm.syncTags(context.Background(), newSnapshot(), withARN(newSnapshot(tag("a", "1")))); err != nil {
			t.Fatal(err)
		}
		if got := ft.actions(); !reflect.DeepEqual(got, []string{"DeleteTags"}) {
			t.Fatalf("calls: %v", got)
		}
	})

	t.Run("identical tags make no call", func(t *testing.T) {
		rm, ft := newFakeManager()
		if err := rm.syncTags(context.Background(), newSnapshot(tag("a", "1")), withARN(newSnapshot(tag("a", "1")))); err != nil {
			t.Fatal(err)
		}
		if len(ft.calls) != 0 {
			t.Fatalf("unexpected calls: %v", ft.actions())
		}
	})

	t.Run("missing ARN is an error and makes no call", func(t *testing.T) {
		rm, ft := newFakeManager()
		if err := rm.syncTags(context.Background(), newSnapshot(tag("a", "1")), newSnapshot()); err == nil {
			t.Fatal("expected error")
		}
		if len(ft.calls) != 0 {
			t.Fatalf("unexpected calls: %v", ft.actions())
		}
	})
}
