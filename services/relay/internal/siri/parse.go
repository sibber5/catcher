// Copyright Contributors to the Catcher project
// SPDX-License-Identifier: MPL-2.0

package siri

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/sibber5/catcher/services/relay/internal/netbind"
)

// Visit represents a single parsed SIRI-SM MonitoredStopVisit record for
// diagnostic inspection tooling (never used on the hot relay pass-through path).
type Visit struct {
	LineRef                  string
	OperatorRef              string
	VehicleRef               string
	DataFrameRef             string
	DatedVehicleJourneyRef   string
	OriginAimedDepartureTime string
	StopPointRef             string
	RecordedAtTime           string
	ExpectedArrivalTime      string
	AimedArrivalTime         string
	AimedDepartureTime       string
	ExpectedDepartureTime    string
	Lat                      float64
	Lon                      float64
	Bearing                  float64
	Velocity                 float64
	HasLocation              bool
	HasBearing               bool
	HasVelocity              bool
}

type oneOrMany[T any] []T

func (o *oneOrMany[T]) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		*o = nil
		return nil
	}
	if trimmed[0] == '[' {
		var list []T
		if err := json.Unmarshal(trimmed, &list); err != nil {
			return err
		}
		*o = list
		return nil
	}
	var single T
	if err := json.Unmarshal(trimmed, &single); err != nil {
		return err
	}
	*o = []T{single}
	return nil
}

type flexString string

func (s *flexString) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		*s = ""
		return nil
	}
	if trimmed[0] == '"' {
		var str string
		if err := json.Unmarshal(trimmed, &str); err != nil {
			return err
		}
		*s = flexString(str)
		return nil
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()
	var num json.Number
	if err := dec.Decode(&num); err != nil {
		return fmt.Errorf("siri: expected string or number, got %q", string(trimmed))
	}
	*s = flexString(num.String())
	return nil
}

type flexBool struct {
	val bool
	set bool
}

func (b *flexBool) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		b.val = false
		b.set = false
		return nil
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return err
		}
		s = strings.TrimSpace(s)
		if s == "" {
			b.val = false
			b.set = false
			return nil
		}
		parsed, err := strconv.ParseBool(strings.ToLower(s))
		if err != nil {
			return err
		}
		b.val = parsed
		b.set = true
		return nil
	}
	var v bool
	if err := json.Unmarshal(trimmed, &v); err != nil {
		return err
	}
	b.val = v
	b.set = true
	return nil
}

type flexFloat struct {
	val float64
	set bool
}

func (f *flexFloat) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		f.val = 0
		f.set = false
		return nil
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return err
		}
		val, set, err := parseOptionalFloat(s)
		if err != nil {
			return err
		}
		f.val = val
		f.set = set
		return nil
	}
	var v float64
	if err := json.Unmarshal(trimmed, &v); err != nil {
		return err
	}
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return fmt.Errorf("siri: non-finite float %v", v)
	}
	f.val = v
	f.set = true
	return nil
}

func parseOptionalFloat(raw string) (float64, bool, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return 0, false, nil
	}
	v, err := strconv.ParseFloat(trimmed, 64)
	if err != nil {
		return 0, false, err
	}
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return 0, false, fmt.Errorf("non-finite float %q", trimmed)
	}
	return v, true, nil
}

func isValidCoordinate(lat, lon float64) bool {
	if math.IsNaN(lat) || math.IsInf(lat, 0) || math.IsNaN(lon) || math.IsInf(lon, 0) {
		return false
	}
	if lat == 0 && lon == 0 {
		return false
	}
	if math.Abs(lat) > 90 || math.Abs(lon) > 180 {
		return false
	}
	return true
}

const maxJSONErrorNestingDepth = 8

func extractJSONErrorText(raw json.RawMessage, depth int) string {
	if depth > maxJSONErrorNestingDepth {
		return ""
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return ""
	}
	switch trimmed[0] {
	case '"':
		var s string
		if err := json.Unmarshal(trimmed, &s); err == nil {
			return strings.TrimSpace(s)
		}
	case '[':
		var items []json.RawMessage
		if err := json.Unmarshal(trimmed, &items); err == nil {
			for _, item := range items {
				if msg := extractJSONErrorText(item, depth+1); msg != "" {
					return msg
				}
			}
		}
	case '{':
		var obj map[string]json.RawMessage
		if err := json.Unmarshal(trimmed, &obj); err == nil {
			for _, key := range []string{"value", "Value", "#text", "text", "Text", "ErrorText", "Description"} {
				if v, ok := obj[key]; ok {
					if msg := extractJSONErrorText(v, depth+1); msg != "" {
						return msg
					}
				}
			}
		}
	}
	return ""
}

func extractJSONErrorDetail(raw json.RawMessage, depth int) string {
	if depth > maxJSONErrorNestingDepth {
		return ""
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return ""
	}
	switch trimmed[0] {
	case '"':
		return extractJSONErrorText(trimmed, depth+1)
	case '[':
		var items []json.RawMessage
		if err := json.Unmarshal(trimmed, &items); err == nil {
			for _, item := range items {
				if msg := extractJSONErrorDetail(item, depth+1); msg != "" {
					return msg
				}
			}
		}
	case '{':
		var obj map[string]json.RawMessage
		if err := json.Unmarshal(trimmed, &obj); err == nil {
			for _, key := range []string{"ErrorText", "Description", "value", "Value", "#text", "text", "Text"} {
				if v, ok := obj[key]; ok {
					if msg := extractJSONErrorText(v, depth+1); msg != "" {
						return msg
					}
				}
			}
		}
	}
	return ""
}

func isIgnoredJSONErrorMetadataKey(key string) bool {
	if key == "" || strings.HasPrefix(key, "@") || strings.HasPrefix(key, "xmlns") {
		return true
	}
	switch key {
	case "lang", "xml:lang", "version":
		return true
	default:
		return false
	}
}

type jsonErrorCondition struct {
	Description string
	ErrorText   string
	ErrorName   string
	ErrorDetail string
}

func (ec *jsonErrorCondition) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		*ec = jsonErrorCondition{}
		return nil
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return err
		}
		*ec = jsonErrorCondition{Description: strings.TrimSpace(s)}
		return nil
	}
	if trimmed[0] != '{' {
		*ec = jsonErrorCondition{}
		return nil
	}

	var fields map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &fields); err != nil {
		return err
	}

	keys := make([]string, 0, len(fields))
	for k := range fields {
		keys = append(keys, k)
	}
	slices.Sort(keys)

	var out jsonErrorCondition
	var otherDetail string
	hasOther := false

	for _, key := range keys {
		val := bytes.TrimSpace(fields[key])
		if len(val) == 0 || bytes.Equal(val, []byte("null")) {
			continue
		}
		switch key {
		case "Description":
			out.Description = extractJSONErrorText(val, 0)
		case "ErrorText":
			out.ErrorText = extractJSONErrorText(val, 0)
		default:
			if isIgnoredJSONErrorMetadataKey(key) || bytes.Equal(val, []byte("false")) {
				continue
			}
			detail := extractJSONErrorDetail(val, 0)
			if key == "OtherError" {
				hasOther = true
				otherDetail = detail
				continue
			}
			if out.ErrorName == "" {
				out.ErrorName = key
				out.ErrorDetail = detail
			}
		}
	}
	if out.ErrorName == "" && hasOther {
		out.ErrorName = "OtherError"
		out.ErrorDetail = otherDetail
	}
	*ec = out
	return nil
}

func (ec *jsonErrorCondition) typedError() (name, detailText string) {
	if ec == nil {
		return "", ""
	}
	return ec.ErrorName, ec.ErrorDetail
}

func formatTypedErrorConditionRaw(name, detailText, outerDesc, outerErrText string) string {
	parts := make([]string, 0, 4)
	addPart := func(raw string) {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" || slices.Contains(parts, trimmed) {
			return
		}
		parts = append(parts, trimmed)
	}
	addPart(name)
	addPart(detailText)
	addPart(outerDesc)
	addPart(outerErrText)
	if len(parts) == 0 {
		return ""
	}
	return strings.Join(parts, ": ")
}

func jsonErrorConditionMessage(conds []jsonErrorCondition, redact func(string) string) string {
	for i := range conds {
		ec := &conds[i]
		name, detailText := ec.typedError()
		if raw := formatTypedErrorConditionRaw(name, detailText, ec.Description, ec.ErrorText); raw != "" {
			return sanitizeSIRIErrorTextWithRedactor(raw, redact)
		}
	}
	return ""
}

type jsonServiceDelivery struct {
	Status                 flexBool                       `json:"Status"`
	ErrorCondition         oneOrMany[jsonErrorCondition]  `json:"ErrorCondition"`
	StopMonitoringDelivery oneOrMany[jsonStopMonDelivery] `json:"StopMonitoringDelivery"`
}

type jsonSIRIEnvelope struct {
	ServiceDelivery *jsonServiceDelivery `json:"ServiceDelivery"`
}

type jsonSIRIDocument struct {
	Siri *jsonSIRIEnvelope `json:"Siri"`
}

type jsonStopMonDelivery struct {
	Status             flexBool                      `json:"Status"`
	ErrorCondition     oneOrMany[jsonErrorCondition] `json:"ErrorCondition"`
	MonitoredStopVisit oneOrMany[jsonStopVisit]      `json:"MonitoredStopVisit"`
}

type jsonStopVisit struct {
	RecordedAtTime          string                      `json:"RecordedAtTime"`
	MonitoredVehicleJourney jsonMonitoredVehicleJourney `json:"MonitoredVehicleJourney"`
}

type jsonMonitoredVehicleJourney struct {
	LineRef                  flexString `json:"LineRef"`
	OperatorRef              flexString `json:"OperatorRef"`
	VehicleRef               flexString `json:"VehicleRef"`
	OriginAimedDepartureTime string     `json:"OriginAimedDepartureTime"`
	FramedVehicleJourneyRef  struct {
		DataFrameRef           flexString `json:"DataFrameRef"`
		DatedVehicleJourneyRef flexString `json:"DatedVehicleJourneyRef"`
	} `json:"FramedVehicleJourneyRef"`
	VehicleLocation *struct {
		Latitude  flexFloat `json:"Latitude"`
		Longitude flexFloat `json:"Longitude"`
	} `json:"VehicleLocation"`
	Bearing       flexFloat `json:"Bearing"`
	Velocity      flexFloat `json:"Velocity"`
	MonitoredCall struct {
		StopPointRef          flexString `json:"StopPointRef"`
		AimedArrivalTime      string     `json:"AimedArrivalTime"`
		ExpectedArrivalTime   string     `json:"ExpectedArrivalTime"`
		AimedDepartureTime    string     `json:"AimedDepartureTime"`
		ExpectedDepartureTime string     `json:"ExpectedDepartureTime"`
	} `json:"MonitoredCall"`
}

// ParseJSONVisits decodes MOT SIRI-SM v2.8 JSON visits from r.
func ParseJSONVisits(r io.Reader) ([]Visit, error) {
	return ParseJSONVisitsWithRedactor(r, nil)
}

// ParseJSONVisitsWithRedactor decodes MOT SIRI-SM v2.8 JSON visits from r,
// applying redact (when non-nil) to error text prior to sanitization and truncation.
func ParseJSONVisitsWithRedactor(r io.Reader, redact func(string) string) ([]Visit, error) {
	if r == nil {
		return nil, errors.New("siri: json reader must not be nil")
	}

	var doc jsonSIRIDocument
	if err := json.NewDecoder(r).Decode(&doc); err != nil {
		return nil, wrapParseError("siri: decode json visits", err, redact)
	}
	if doc.Siri == nil || doc.Siri.ServiceDelivery == nil {
		return nil, errors.New("siri: json response missing Siri.ServiceDelivery")
	}

	sd := doc.Siri.ServiceDelivery
	if len(sd.ErrorCondition) > 0 {
		if msg := jsonErrorConditionMessage(sd.ErrorCondition, redact); msg != "" {
			return nil, fmt.Errorf("siri: json error condition: %s", msg)
		}
		return nil, errors.New("siri: json error condition returned")
	}
	if sd.Status.set && !sd.Status.val {
		return nil, errors.New("siri: json service delivery status is false")
	}

	deliveries := sd.StopMonitoringDelivery
	total := 0
	for _, d := range deliveries {
		if len(d.ErrorCondition) > 0 {
			if msg := jsonErrorConditionMessage(d.ErrorCondition, redact); msg != "" {
				return nil, fmt.Errorf("siri: json error condition: %s", msg)
			}
			return nil, errors.New("siri: json error condition returned")
		}
		if d.Status.set && !d.Status.val {
			return nil, errors.New("siri: json stop monitoring delivery status is false")
		}
		total += len(d.MonitoredStopVisit)
	}

	visits := make([]Visit, 0, total)
	for _, d := range deliveries {
		for _, item := range d.MonitoredStopVisit {
			mvj := item.MonitoredVehicleJourney
			v := Visit{
				LineRef:                  strings.TrimSpace(string(mvj.LineRef)),
				OperatorRef:              strings.TrimSpace(string(mvj.OperatorRef)),
				VehicleRef:               strings.TrimSpace(string(mvj.VehicleRef)),
				DataFrameRef:             strings.TrimSpace(string(mvj.FramedVehicleJourneyRef.DataFrameRef)),
				DatedVehicleJourneyRef:   strings.TrimSpace(string(mvj.FramedVehicleJourneyRef.DatedVehicleJourneyRef)),
				OriginAimedDepartureTime: strings.TrimSpace(mvj.OriginAimedDepartureTime),
				StopPointRef:             strings.TrimSpace(string(mvj.MonitoredCall.StopPointRef)),
				RecordedAtTime:           strings.TrimSpace(item.RecordedAtTime),
				ExpectedArrivalTime:      strings.TrimSpace(mvj.MonitoredCall.ExpectedArrivalTime),
				AimedArrivalTime:         strings.TrimSpace(mvj.MonitoredCall.AimedArrivalTime),
				AimedDepartureTime:       strings.TrimSpace(mvj.MonitoredCall.AimedDepartureTime),
				ExpectedDepartureTime:    strings.TrimSpace(mvj.MonitoredCall.ExpectedDepartureTime),
				Bearing:                  mvj.Bearing.val,
				Velocity:                 mvj.Velocity.val,
				HasBearing:               mvj.Bearing.set,
				HasVelocity:              mvj.Velocity.set,
			}
			if mvj.VehicleLocation != nil && mvj.VehicleLocation.Latitude.set && mvj.VehicleLocation.Longitude.set {
				lat := mvj.VehicleLocation.Latitude.val
				lon := mvj.VehicleLocation.Longitude.val
				if isValidCoordinate(lat, lon) {
					v.Lat = lat
					v.Lon = lon
					v.HasLocation = true
				}
			}
			visits = append(visits, v)
		}
	}
	return visits, nil
}

type xmlSOAPFault struct {
	FaultCode   string `xml:"faultcode"`
	FaultString string `xml:"faultstring"`
	Code        struct {
		Value string `xml:"Value"`
	} `xml:"Code"`
	Reason struct {
		Texts []string `xml:"Text"`
	} `xml:"Reason"`
}

type xmlErrorDetail struct {
	ErrorText   string `xml:"ErrorText"`
	Description string `xml:"Description"`
	CharData    string `xml:",chardata"`
}

func (d *xmlErrorDetail) text() string {
	if d == nil {
		return ""
	}
	if msg := strings.TrimSpace(d.ErrorText); msg != "" {
		return msg
	}
	if msg := strings.TrimSpace(d.Description); msg != "" {
		return msg
	}
	return strings.TrimSpace(d.CharData)
}

type xmlSOAPErrorCondition struct {
	Description string
	ErrorText   string
	ErrorName   string
	ErrorDetail string
}

func (ec *xmlSOAPErrorCondition) UnmarshalXML(d *xml.Decoder, start xml.StartElement) error {
	var directCharData strings.Builder
	var otherDetail string
	hasOther := false

	for {
		tok, err := d.Token()
		if err != nil {
			return err
		}
		switch t := tok.(type) {
		case xml.StartElement:
			local := strings.TrimSpace(t.Name.Local)
			switch local {
			case "Description":
				var text string
				if err := d.DecodeElement(&text, &t); err != nil {
					return err
				}
				if trimmed := strings.TrimSpace(text); trimmed != "" && ec.Description == "" {
					ec.Description = trimmed
				}
			case "ErrorText":
				var text string
				if err := d.DecodeElement(&text, &t); err != nil {
					return err
				}
				if trimmed := strings.TrimSpace(text); trimmed != "" && ec.ErrorText == "" {
					ec.ErrorText = trimmed
				}
			default:
				var detail xmlErrorDetail
				if err := d.DecodeElement(&detail, &t); err != nil {
					return err
				}
				if local == "OtherError" {
					hasOther = true
					otherDetail = detail.text()
				} else if local != "" && ec.ErrorName == "" {
					ec.ErrorName = local
					ec.ErrorDetail = detail.text()
				}
			}
		case xml.CharData:
			directCharData.Write(t)
		case xml.EndElement:
			if t.Name == start.Name {
				if ec.ErrorName == "" && hasOther {
					ec.ErrorName = "OtherError"
					ec.ErrorDetail = otherDetail
				}
				if ec.Description == "" && ec.ErrorText == "" && ec.ErrorName == "" {
					if trimmed := strings.TrimSpace(directCharData.String()); trimmed != "" {
						ec.Description = trimmed
					}
				}
				return nil
			}
		}
	}
}

func (ec *xmlSOAPErrorCondition) typedError() (name, detailText string) {
	if ec == nil {
		return "", ""
	}
	return ec.ErrorName, ec.ErrorDetail
}

type xmlSOAPSiriWrapper struct {
	ServiceDelivery *xmlSOAPServiceDelivery `xml:"ServiceDelivery"`
}

type xmlSOAPDelivery struct {
	Status             string                 `xml:"Status"`
	ErrorCondition     *xmlSOAPErrorCondition `xml:"ErrorCondition"`
	MonitoredStopVisit []struct {
		RecordedAtTime          string                     `xml:"RecordedAtTime"`
		MonitoredVehicleJourney xmlMonitoredVehicleJourney `xml:"MonitoredVehicleJourney"`
	} `xml:"MonitoredStopVisit"`
}

type xmlSOAPServiceDelivery struct {
	Status                 string                 `xml:"Status"`
	ErrorCondition         *xmlSOAPErrorCondition `xml:"ErrorCondition"`
	StopMonitoringDelivery []xmlSOAPDelivery      `xml:"StopMonitoringDelivery"`
}

type xmlSOAPAnswer struct {
	Status                 string                  `xml:"Status"`
	ErrorCondition         *xmlSOAPErrorCondition  `xml:"ErrorCondition"`
	StopMonitoringDelivery []xmlSOAPDelivery       `xml:"StopMonitoringDelivery"`
	ServiceDelivery        *xmlSOAPServiceDelivery `xml:"ServiceDelivery"`
	Siri                   *xmlSOAPSiriWrapper     `xml:"Siri"`
}

type xmlSOAPStopMonitoringResponse struct {
	Status                 string                  `xml:"Status"`
	ErrorCondition         *xmlSOAPErrorCondition  `xml:"ErrorCondition"`
	Answer                 *xmlSOAPAnswer          `xml:"Answer"`
	StopMonitoringDelivery []xmlSOAPDelivery       `xml:"StopMonitoringDelivery"`
	ServiceDelivery        *xmlSOAPServiceDelivery `xml:"ServiceDelivery"`
	Siri                   *xmlSOAPSiriWrapper     `xml:"Siri"`
}

type xmlSOAPResponseEnvelope struct {
	Body struct {
		Fault                            *xmlSOAPFault                  `xml:"Fault"`
		ErrorCondition                   *xmlSOAPErrorCondition         `xml:"ErrorCondition"`
		ServiceDelivery                  *xmlSOAPServiceDelivery        `xml:"ServiceDelivery"`
		Siri                             *xmlSOAPSiriWrapper            `xml:"Siri"`
		GetStopMonitoringServiceResponse *xmlSOAPStopMonitoringResponse `xml:"GetStopMonitoringServiceResponse"`
		GetStopMonitoringResponse        *xmlSOAPStopMonitoringResponse `xml:"GetStopMonitoringResponse"`
	} `xml:"Body"`
}

func sanitizeSIRIErrorTextWithRedactor(raw string, redact func(string) string) string {
	const maxLen = 256
	s := strings.TrimSpace(raw)
	if redact != nil {
		s = redact(s)
	}
	s = netbind.SafeError(errors.New(s))
	if redact != nil {
		s = redact(s)
	}
	safe := strings.Join(strings.Fields(s), " ")
	if len(safe) <= maxLen {
		return safe
	}
	cut := maxLen
	for cut > 0 && !utf8.RuneStart(safe[cut]) {
		cut--
	}
	return safe[:cut]
}

func sanitizeSIRIErrorText(raw, secret string) string {
	if secret == "" {
		return sanitizeSIRIErrorTextWithRedactor(raw, nil)
	}
	return sanitizeSIRIErrorTextWithRedactor(raw, func(msg string) string {
		return redactSecret(msg, secret)
	})
}

func wrapParseError(prefix string, err error, redact func(string) string) error {
	safeMsg := sanitizeSIRIErrorTextWithRedactor(err.Error(), redact)
	switch {
	case errors.Is(err, ErrPayloadTooLarge):
		return fmt.Errorf("%s: %w (%s)", prefix, ErrPayloadTooLarge, safeMsg)
	case errors.Is(err, context.Canceled):
		return fmt.Errorf("%s: %w (%s)", prefix, context.Canceled, safeMsg)
	case errors.Is(err, context.DeadlineExceeded):
		return fmt.Errorf("%s: %w (%s)", prefix, context.DeadlineExceeded, safeMsg)
	default:
		return fmt.Errorf("%s: %s", prefix, safeMsg)
	}
}

func soapFaultMessage(fault *xmlSOAPFault) string {
	if fault == nil {
		return ""
	}
	code := strings.TrimSpace(fault.FaultCode)
	if code == "" {
		code = strings.TrimSpace(fault.Code.Value)
	}
	msg := strings.TrimSpace(fault.FaultString)
	if msg == "" {
		for _, text := range fault.Reason.Texts {
			if trimmed := strings.TrimSpace(text); trimmed != "" {
				msg = trimmed
				break
			}
		}
	}
	switch {
	case code != "" && msg != "":
		return code + ": " + msg
	case msg != "":
		return msg
	case code != "":
		return code
	default:
		return ""
	}
}

func soapErrorConditionRaw(ec *xmlSOAPErrorCondition) string {
	if ec == nil {
		return ""
	}
	name, detailText := ec.typedError()
	return formatTypedErrorConditionRaw(name, detailText, ec.Description, ec.ErrorText)
}

func soapErrorConditionMessage(ec *xmlSOAPErrorCondition, redact func(string) string) string {
	raw := soapErrorConditionRaw(ec)
	if raw == "" {
		return ""
	}
	return sanitizeSIRIErrorTextWithRedactor(raw, redact)
}

func extractSOAPErrorDetail(payload []byte) string {
	var doc xmlSOAPResponseEnvelope
	if err := xml.Unmarshal(payload, &doc); err != nil {
		return ""
	}
	if doc.Body.Fault != nil {
		if msg := soapFaultMessage(doc.Body.Fault); msg != "" {
			return msg
		}
		return "SOAP Fault returned"
	}
	if doc.Body.ErrorCondition != nil {
		if msg := soapErrorConditionRaw(doc.Body.ErrorCondition); msg != "" {
			return msg
		}
		return "SOAP ErrorCondition returned"
	}
	if sd := doc.Body.ServiceDelivery; sd != nil {
		if msg := extractSOAPServiceDeliveryError(sd); msg != "" {
			return msg
		}
	}
	if doc.Body.Siri != nil && doc.Body.Siri.ServiceDelivery != nil {
		if msg := extractSOAPServiceDeliveryError(doc.Body.Siri.ServiceDelivery); msg != "" {
			return msg
		}
	}
	resp := doc.Body.GetStopMonitoringServiceResponse
	if resp == nil {
		resp = doc.Body.GetStopMonitoringResponse
	}
	if resp == nil {
		return ""
	}
	if resp.ErrorCondition != nil {
		if msg := soapErrorConditionRaw(resp.ErrorCondition); msg != "" {
			return msg
		}
		return "SOAP ErrorCondition returned"
	}
	for i := range resp.StopMonitoringDelivery {
		if ec := resp.StopMonitoringDelivery[i].ErrorCondition; ec != nil {
			if msg := soapErrorConditionRaw(ec); msg != "" {
				return msg
			}
			return "SOAP ErrorCondition returned"
		}
	}
	if resp.ServiceDelivery != nil {
		if msg := extractSOAPServiceDeliveryError(resp.ServiceDelivery); msg != "" {
			return msg
		}
	}
	if resp.Siri != nil && resp.Siri.ServiceDelivery != nil {
		if msg := extractSOAPServiceDeliveryError(resp.Siri.ServiceDelivery); msg != "" {
			return msg
		}
	}
	if answer := resp.Answer; answer != nil {
		if answer.ErrorCondition != nil {
			if msg := soapErrorConditionRaw(answer.ErrorCondition); msg != "" {
				return msg
			}
			return "SOAP ErrorCondition returned"
		}
		for i := range answer.StopMonitoringDelivery {
			if ec := answer.StopMonitoringDelivery[i].ErrorCondition; ec != nil {
				if msg := soapErrorConditionRaw(ec); msg != "" {
					return msg
				}
				return "SOAP ErrorCondition returned"
			}
		}
		if answer.ServiceDelivery != nil {
			if msg := extractSOAPServiceDeliveryError(answer.ServiceDelivery); msg != "" {
				return msg
			}
		}
		if answer.Siri != nil && answer.Siri.ServiceDelivery != nil {
			if msg := extractSOAPServiceDeliveryError(answer.Siri.ServiceDelivery); msg != "" {
				return msg
			}
		}
	}
	return ""
}

func extractSOAPServiceDeliveryError(sd *xmlSOAPServiceDelivery) string {
	if sd == nil {
		return ""
	}
	if sd.ErrorCondition != nil {
		if msg := soapErrorConditionRaw(sd.ErrorCondition); msg != "" {
			return msg
		}
		return "SOAP ErrorCondition returned"
	}
	for i := range sd.StopMonitoringDelivery {
		if ec := sd.StopMonitoringDelivery[i].ErrorCondition; ec != nil {
			if msg := soapErrorConditionRaw(ec); msg != "" {
				return msg
			}
			return "SOAP ErrorCondition returned"
		}
	}
	return ""
}

func checkSOAPStatusAndError(status string, ec *xmlSOAPErrorCondition, label string, redact func(string) string) error {
	if ec != nil {
		if msg := soapErrorConditionMessage(ec, redact); msg != "" {
			return fmt.Errorf("siri: soap error condition: %s", msg)
		}
		return errors.New("siri: soap error condition returned")
	}
	if strings.EqualFold(strings.TrimSpace(status), "false") {
		return fmt.Errorf("siri: soap %s status is false", label)
	}
	return nil
}

type xmlMonitoredVehicleJourney struct {
	LineRef                  string `xml:"LineRef"`
	OperatorRef              string `xml:"OperatorRef"`
	VehicleRef               string `xml:"VehicleRef"`
	OriginAimedDepartureTime string `xml:"OriginAimedDepartureTime"`
	FramedVehicleJourneyRef  struct {
		DataFrameRef           string `xml:"DataFrameRef"`
		DatedVehicleJourneyRef string `xml:"DatedVehicleJourneyRef"`
	} `xml:"FramedVehicleJourneyRef"`
	VehicleLocation *struct {
		Latitude  string `xml:"Latitude"`
		Longitude string `xml:"Longitude"`
	} `xml:"VehicleLocation"`
	Bearing       string `xml:"Bearing"`
	Velocity      string `xml:"Velocity"`
	MonitoredCall struct {
		StopPointRef          string `xml:"StopPointRef"`
		AimedArrivalTime      string `xml:"AimedArrivalTime"`
		ExpectedArrivalTime   string `xml:"ExpectedArrivalTime"`
		AimedDepartureTime    string `xml:"AimedDepartureTime"`
		ExpectedDepartureTime string `xml:"ExpectedDepartureTime"`
	} `xml:"MonitoredCall"`
}

// ParseSOAPVisits decodes MOT SIRI-SM v2.8 SOAP XML visits from r.
func ParseSOAPVisits(r io.Reader) ([]Visit, error) {
	return ParseSOAPVisitsWithRedactor(r, nil)
}

// ParseSOAPVisitsWithRedactor decodes MOT SIRI-SM v2.8 SOAP XML visits from r,
// applying redact (when non-nil) to error text prior to sanitization and truncation.
func ParseSOAPVisitsWithRedactor(r io.Reader, redact func(string) string) ([]Visit, error) {
	if r == nil {
		return nil, errors.New("siri: soap reader must not be nil")
	}

	var doc xmlSOAPResponseEnvelope
	if err := xml.NewDecoder(r).Decode(&doc); err != nil {
		return nil, wrapParseError("siri: decode soap visits", err, redact)
	}

	if fault := doc.Body.Fault; fault != nil {
		if msg := soapFaultMessage(fault); msg != "" {
			return nil, fmt.Errorf("siri: soap fault: %s", sanitizeSIRIErrorTextWithRedactor(msg, redact))
		}
		return nil, errors.New("siri: soap fault returned")
	}

	if doc.Body.ErrorCondition != nil {
		if msg := soapErrorConditionMessage(doc.Body.ErrorCondition, redact); msg != "" {
			return nil, fmt.Errorf("siri: soap error condition: %s", msg)
		}
		return nil, errors.New("siri: soap error condition returned")
	}

	var deliveries []xmlSOAPDelivery
	hasResponseContainer := false

	if sd := doc.Body.ServiceDelivery; sd != nil {
		hasResponseContainer = true
		if err := checkSOAPStatusAndError(sd.Status, sd.ErrorCondition, "service delivery", redact); err != nil {
			return nil, err
		}
		deliveries = append(deliveries, sd.StopMonitoringDelivery...)
	}
	if doc.Body.Siri != nil && doc.Body.Siri.ServiceDelivery != nil {
		hasResponseContainer = true
		sd := doc.Body.Siri.ServiceDelivery
		if err := checkSOAPStatusAndError(sd.Status, sd.ErrorCondition, "service delivery", redact); err != nil {
			return nil, err
		}
		deliveries = append(deliveries, sd.StopMonitoringDelivery...)
	}

	resp := doc.Body.GetStopMonitoringServiceResponse
	if resp == nil {
		resp = doc.Body.GetStopMonitoringResponse
	}
	if resp != nil {
		hasResponseContainer = true
		if err := checkSOAPStatusAndError(resp.Status, resp.ErrorCondition, "response", redact); err != nil {
			return nil, err
		}
		deliveries = append(deliveries, resp.StopMonitoringDelivery...)
		if sd := resp.ServiceDelivery; sd != nil {
			if err := checkSOAPStatusAndError(sd.Status, sd.ErrorCondition, "service delivery", redact); err != nil {
				return nil, err
			}
			deliveries = append(deliveries, sd.StopMonitoringDelivery...)
		}
		if resp.Siri != nil && resp.Siri.ServiceDelivery != nil {
			sd := resp.Siri.ServiceDelivery
			if err := checkSOAPStatusAndError(sd.Status, sd.ErrorCondition, "service delivery", redact); err != nil {
				return nil, err
			}
			deliveries = append(deliveries, sd.StopMonitoringDelivery...)
		}
		if answer := resp.Answer; answer != nil {
			if err := checkSOAPStatusAndError(answer.Status, answer.ErrorCondition, "answer", redact); err != nil {
				return nil, err
			}
			deliveries = append(deliveries, answer.StopMonitoringDelivery...)
			if sd := answer.ServiceDelivery; sd != nil {
				if err := checkSOAPStatusAndError(sd.Status, sd.ErrorCondition, "service delivery", redact); err != nil {
					return nil, err
				}
				deliveries = append(deliveries, sd.StopMonitoringDelivery...)
			}
			if answer.Siri != nil && answer.Siri.ServiceDelivery != nil {
				sd := answer.Siri.ServiceDelivery
				if err := checkSOAPStatusAndError(sd.Status, sd.ErrorCondition, "service delivery", redact); err != nil {
					return nil, err
				}
				deliveries = append(deliveries, sd.StopMonitoringDelivery...)
			}
		}
	}

	if !hasResponseContainer {
		return nil, errors.New("siri: soap response body missing ServiceDelivery, Siri.ServiceDelivery, GetStopMonitoringServiceResponse, or GetStopMonitoringResponse")
	}

	total := 0
	for _, d := range deliveries {
		if err := checkSOAPStatusAndError(d.Status, d.ErrorCondition, "stop monitoring delivery", redact); err != nil {
			return nil, err
		}
		total += len(d.MonitoredStopVisit)
	}

	visits := make([]Visit, 0, total)
	for _, d := range deliveries {
		for _, item := range d.MonitoredStopVisit {
			mvj := item.MonitoredVehicleJourney
			bearing, bearingSet, err := parseOptionalFloat(mvj.Bearing)
			if err != nil {
				return nil, fmt.Errorf("siri: parse soap Bearing: %s", sanitizeSIRIErrorTextWithRedactor(err.Error(), redact))
			}
			velocity, velocitySet, err := parseOptionalFloat(mvj.Velocity)
			if err != nil {
				return nil, fmt.Errorf("siri: parse soap Velocity: %s", sanitizeSIRIErrorTextWithRedactor(err.Error(), redact))
			}
			v := Visit{
				LineRef:                  strings.TrimSpace(mvj.LineRef),
				OperatorRef:              strings.TrimSpace(mvj.OperatorRef),
				VehicleRef:               strings.TrimSpace(mvj.VehicleRef),
				DataFrameRef:             strings.TrimSpace(mvj.FramedVehicleJourneyRef.DataFrameRef),
				DatedVehicleJourneyRef:   strings.TrimSpace(mvj.FramedVehicleJourneyRef.DatedVehicleJourneyRef),
				OriginAimedDepartureTime: strings.TrimSpace(mvj.OriginAimedDepartureTime),
				StopPointRef:             strings.TrimSpace(mvj.MonitoredCall.StopPointRef),
				RecordedAtTime:           strings.TrimSpace(item.RecordedAtTime),
				ExpectedArrivalTime:      strings.TrimSpace(mvj.MonitoredCall.ExpectedArrivalTime),
				AimedArrivalTime:         strings.TrimSpace(mvj.MonitoredCall.AimedArrivalTime),
				AimedDepartureTime:       strings.TrimSpace(mvj.MonitoredCall.AimedDepartureTime),
				ExpectedDepartureTime:    strings.TrimSpace(mvj.MonitoredCall.ExpectedDepartureTime),
				Bearing:                  bearing,
				Velocity:                 velocity,
				HasBearing:               bearingSet,
				HasVelocity:              velocitySet,
			}
			if mvj.VehicleLocation != nil {
				lat, latSet, latErr := parseOptionalFloat(mvj.VehicleLocation.Latitude)
				if latErr != nil {
					return nil, fmt.Errorf("siri: parse soap Latitude: %s", sanitizeSIRIErrorTextWithRedactor(latErr.Error(), redact))
				}
				lon, lonSet, lonErr := parseOptionalFloat(mvj.VehicleLocation.Longitude)
				if lonErr != nil {
					return nil, fmt.Errorf("siri: parse soap Longitude: %s", sanitizeSIRIErrorTextWithRedactor(lonErr.Error(), redact))
				}
				if latSet && lonSet && isValidCoordinate(lat, lon) {
					v.Lat = lat
					v.Lon = lon
					v.HasLocation = true
				}
			}
			visits = append(visits, v)
		}
	}
	return visits, nil
}
