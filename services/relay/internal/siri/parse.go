// Copyright Contributors to the Catcher project
// SPDX-License-Identifier: MPL-2.0

package siri

import (
	"bytes"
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
		return fmt.Errorf("siri: expected string or number, got %q", safeSIRIErrorText(string(trimmed)))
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

type jsonErrorDetail struct {
	ErrorText   string `json:"ErrorText"`
	Description string `json:"Description"`
}

func (d *jsonErrorDetail) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return err
		}
		d.ErrorText = s
		return nil
	}
	type alias jsonErrorDetail
	var obj alias
	if err := json.Unmarshal(trimmed, &obj); err != nil {
		return err
	}
	*d = jsonErrorDetail(obj)
	return nil
}

func (d *jsonErrorDetail) text() string {
	if d == nil {
		return ""
	}
	if msg := strings.TrimSpace(d.ErrorText); msg != "" {
		return msg
	}
	return strings.TrimSpace(d.Description)
}

type jsonErrorCondition struct {
	Description                       string           `json:"Description"`
	ErrorText                         string           `json:"ErrorText"`
	CapabilityNotSupportedError       *jsonErrorDetail `json:"CapabilityNotSupportedError"`
	AccessNotAllowedError             *jsonErrorDetail `json:"AccessNotAllowedError"`
	AllowedResourceUsageExceededError *jsonErrorDetail `json:"AllowedResourceUsageExceededError"`
	ServiceNotAvailableError          *jsonErrorDetail `json:"ServiceNotAvailableError"`
	NoInfoForTopicError               *jsonErrorDetail `json:"NoInfoForTopicError"`
	InvalidDataReferencesError        *jsonErrorDetail `json:"InvalidDataReferencesError"`
	BeyondDataHorizon                 *jsonErrorDetail `json:"BeyondDataHorizon"`
	UnknownParticipantError           *jsonErrorDetail `json:"UnknownParticipantError"`
	OtherError                        *jsonErrorDetail `json:"OtherError"`
}

func (ec *jsonErrorCondition) typedError() (name, detailText string) {
	if ec == nil {
		return "", ""
	}
	switch {
	case ec.CapabilityNotSupportedError != nil:
		return "CapabilityNotSupportedError", ec.CapabilityNotSupportedError.text()
	case ec.AccessNotAllowedError != nil:
		return "AccessNotAllowedError", ec.AccessNotAllowedError.text()
	case ec.AllowedResourceUsageExceededError != nil:
		return "AllowedResourceUsageExceededError", ec.AllowedResourceUsageExceededError.text()
	case ec.ServiceNotAvailableError != nil:
		return "ServiceNotAvailableError", ec.ServiceNotAvailableError.text()
	case ec.NoInfoForTopicError != nil:
		return "NoInfoForTopicError", ec.NoInfoForTopicError.text()
	case ec.InvalidDataReferencesError != nil:
		return "InvalidDataReferencesError", ec.InvalidDataReferencesError.text()
	case ec.BeyondDataHorizon != nil:
		return "BeyondDataHorizon", ec.BeyondDataHorizon.text()
	case ec.UnknownParticipantError != nil:
		return "UnknownParticipantError", ec.UnknownParticipantError.text()
	case ec.OtherError != nil:
		return "OtherError", ec.OtherError.text()
	default:
		return "", ""
	}
}

func formatTypedErrorCondition(name, detailText, outerDesc, outerErrText string) string {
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
	return safeSIRIErrorText(strings.Join(parts, ": "))
}

func jsonErrorConditionMessage(conds []jsonErrorCondition) string {
	for i := range conds {
		ec := &conds[i]
		name, detailText := ec.typedError()
		if msg := formatTypedErrorCondition(name, detailText, ec.Description, ec.ErrorText); msg != "" {
			return msg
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
	MonitoringRef      flexString                    `json:"MonitoringRef"`
	MonitoredStopVisit oneOrMany[jsonStopVisit]      `json:"MonitoredStopVisit"`
}

type jsonStopVisit struct {
	RecordedAtTime          string                      `json:"RecordedAtTime"`
	MonitoringRef           flexString                  `json:"MonitoringRef"`
	MonitoredVehicleJourney jsonMonitoredVehicleJourney `json:"MonitoredVehicleJourney"`
}

type jsonMonitoredVehicleJourney struct {
	LineRef                  flexString `json:"LineRef"`
	PublishedLineName        flexString `json:"PublishedLineName"`
	OperatorRef              flexString `json:"OperatorRef"`
	OriginRef                flexString `json:"OriginRef"`
	DestinationRef           flexString `json:"DestinationRef"`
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
	if r == nil {
		return nil, errors.New("siri: json reader must not be nil")
	}

	var doc jsonSIRIDocument
	if err := json.NewDecoder(r).Decode(&doc); err != nil {
		return nil, fmt.Errorf("siri: decode json visits: %w", err)
	}
	if doc.Siri == nil || doc.Siri.ServiceDelivery == nil {
		return nil, errors.New("siri: json response missing Siri.ServiceDelivery")
	}

	sd := doc.Siri.ServiceDelivery
	if len(sd.ErrorCondition) > 0 {
		if msg := jsonErrorConditionMessage(sd.ErrorCondition); msg != "" {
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
			if msg := jsonErrorConditionMessage(d.ErrorCondition); msg != "" {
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
	Description                       string          `xml:"Description"`
	ErrorText                         string          `xml:"ErrorText"`
	CapabilityNotSupportedError       *xmlErrorDetail `xml:"CapabilityNotSupportedError"`
	AccessNotAllowedError             *xmlErrorDetail `xml:"AccessNotAllowedError"`
	AllowedResourceUsageExceededError *xmlErrorDetail `xml:"AllowedResourceUsageExceededError"`
	ServiceNotAvailableError          *xmlErrorDetail `xml:"ServiceNotAvailableError"`
	NoInfoForTopicError               *xmlErrorDetail `xml:"NoInfoForTopicError"`
	InvalidDataReferencesError        *xmlErrorDetail `xml:"InvalidDataReferencesError"`
	BeyondDataHorizon                 *xmlErrorDetail `xml:"BeyondDataHorizon"`
	UnknownParticipantError           *xmlErrorDetail `xml:"UnknownParticipantError"`
	OtherError                        *xmlErrorDetail `xml:"OtherError"`
}

func (ec *xmlSOAPErrorCondition) typedError() (name, detailText string) {
	if ec == nil {
		return "", ""
	}
	switch {
	case ec.CapabilityNotSupportedError != nil:
		return "CapabilityNotSupportedError", ec.CapabilityNotSupportedError.text()
	case ec.AccessNotAllowedError != nil:
		return "AccessNotAllowedError", ec.AccessNotAllowedError.text()
	case ec.AllowedResourceUsageExceededError != nil:
		return "AllowedResourceUsageExceededError", ec.AllowedResourceUsageExceededError.text()
	case ec.ServiceNotAvailableError != nil:
		return "ServiceNotAvailableError", ec.ServiceNotAvailableError.text()
	case ec.NoInfoForTopicError != nil:
		return "NoInfoForTopicError", ec.NoInfoForTopicError.text()
	case ec.InvalidDataReferencesError != nil:
		return "InvalidDataReferencesError", ec.InvalidDataReferencesError.text()
	case ec.BeyondDataHorizon != nil:
		return "BeyondDataHorizon", ec.BeyondDataHorizon.text()
	case ec.UnknownParticipantError != nil:
		return "UnknownParticipantError", ec.UnknownParticipantError.text()
	case ec.OtherError != nil:
		return "OtherError", ec.OtherError.text()
	default:
		return "", ""
	}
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
	Siri                   *struct {
		ServiceDelivery *xmlSOAPServiceDelivery `xml:"ServiceDelivery"`
	} `xml:"Siri"`
}

type xmlSOAPStopMonitoringResponse struct {
	Status         string                 `xml:"Status"`
	ErrorCondition *xmlSOAPErrorCondition `xml:"ErrorCondition"`
	Answer         *xmlSOAPAnswer         `xml:"Answer"`
}

type xmlSOAPResponseEnvelope struct {
	Body struct {
		Fault                            *xmlSOAPFault                  `xml:"Fault"`
		ErrorCondition                   *xmlSOAPErrorCondition         `xml:"ErrorCondition"`
		ServiceDelivery                  *xmlSOAPServiceDelivery        `xml:"ServiceDelivery"`
		GetStopMonitoringServiceResponse *xmlSOAPStopMonitoringResponse `xml:"GetStopMonitoringServiceResponse"`
		GetStopMonitoringResponse        *xmlSOAPStopMonitoringResponse `xml:"GetStopMonitoringResponse"`
	} `xml:"Body"`
}

func sanitizeSIRIErrorText(raw, secret string) string {
	const maxLen = 256
	safe := strings.Join(strings.Fields(redactSecret(netbind.SafeError(errors.New(strings.TrimSpace(raw))), secret)), " ")
	if len(safe) <= maxLen {
		return safe
	}
	cut := maxLen
	for cut > 0 && !utf8.RuneStart(safe[cut]) {
		cut--
	}
	return safe[:cut]
}

func safeSIRIErrorText(raw string) string {
	return sanitizeSIRIErrorText(raw, "")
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

func soapErrorConditionMessage(ec *xmlSOAPErrorCondition) string {
	if ec == nil {
		return ""
	}
	name, detailText := ec.typedError()
	return formatTypedErrorCondition(name, detailText, ec.Description, ec.ErrorText)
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
		if msg := soapErrorConditionMessage(doc.Body.ErrorCondition); msg != "" {
			return msg
		}
		return "SOAP ErrorCondition returned"
	}
	if sd := doc.Body.ServiceDelivery; sd != nil {
		if msg := extractSOAPServiceDeliveryError(sd); msg != "" {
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
		if msg := soapErrorConditionMessage(resp.ErrorCondition); msg != "" {
			return msg
		}
		return "SOAP ErrorCondition returned"
	}
	if answer := resp.Answer; answer != nil {
		if answer.ErrorCondition != nil {
			if msg := soapErrorConditionMessage(answer.ErrorCondition); msg != "" {
				return msg
			}
			return "SOAP ErrorCondition returned"
		}
		for i := range answer.StopMonitoringDelivery {
			if ec := answer.StopMonitoringDelivery[i].ErrorCondition; ec != nil {
				if msg := soapErrorConditionMessage(ec); msg != "" {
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
		if msg := soapErrorConditionMessage(sd.ErrorCondition); msg != "" {
			return msg
		}
		return "SOAP ErrorCondition returned"
	}
	for i := range sd.StopMonitoringDelivery {
		if ec := sd.StopMonitoringDelivery[i].ErrorCondition; ec != nil {
			if msg := soapErrorConditionMessage(ec); msg != "" {
				return msg
			}
			return "SOAP ErrorCondition returned"
		}
	}
	return ""
}

func checkSOAPStatusAndError(status string, ec *xmlSOAPErrorCondition, label string) error {
	if ec != nil {
		if msg := soapErrorConditionMessage(ec); msg != "" {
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
	if r == nil {
		return nil, errors.New("siri: soap reader must not be nil")
	}

	var doc xmlSOAPResponseEnvelope
	if err := xml.NewDecoder(r).Decode(&doc); err != nil {
		return nil, fmt.Errorf("siri: decode soap visits: %w", err)
	}

	if fault := doc.Body.Fault; fault != nil {
		if msg := soapFaultMessage(fault); msg != "" {
			return nil, fmt.Errorf("siri: soap fault: %s", safeSIRIErrorText(msg))
		}
		return nil, errors.New("siri: soap fault returned")
	}

	if doc.Body.ErrorCondition != nil {
		if msg := soapErrorConditionMessage(doc.Body.ErrorCondition); msg != "" {
			return nil, fmt.Errorf("siri: soap error condition: %s", msg)
		}
		return nil, errors.New("siri: soap error condition returned")
	}

	var deliveries []xmlSOAPDelivery
	hasResponseContainer := false

	if sd := doc.Body.ServiceDelivery; sd != nil {
		hasResponseContainer = true
		if err := checkSOAPStatusAndError(sd.Status, sd.ErrorCondition, "service delivery"); err != nil {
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
		if err := checkSOAPStatusAndError(resp.Status, resp.ErrorCondition, "response"); err != nil {
			return nil, err
		}
		if answer := resp.Answer; answer != nil {
			if err := checkSOAPStatusAndError(answer.Status, answer.ErrorCondition, "answer"); err != nil {
				return nil, err
			}
			deliveries = append(deliveries, answer.StopMonitoringDelivery...)
			if sd := answer.ServiceDelivery; sd != nil {
				if err := checkSOAPStatusAndError(sd.Status, sd.ErrorCondition, "service delivery"); err != nil {
					return nil, err
				}
				deliveries = append(deliveries, sd.StopMonitoringDelivery...)
			}
			if answer.Siri != nil && answer.Siri.ServiceDelivery != nil {
				sd := answer.Siri.ServiceDelivery
				if err := checkSOAPStatusAndError(sd.Status, sd.ErrorCondition, "service delivery"); err != nil {
					return nil, err
				}
				deliveries = append(deliveries, sd.StopMonitoringDelivery...)
			}
		}
	}

	if !hasResponseContainer {
		return nil, errors.New("siri: soap response body missing ServiceDelivery, GetStopMonitoringServiceResponse, or GetStopMonitoringResponse")
	}

	total := 0
	for _, d := range deliveries {
		if err := checkSOAPStatusAndError(d.Status, d.ErrorCondition, "stop monitoring delivery"); err != nil {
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
				return nil, fmt.Errorf("siri: parse soap Bearing: %w", err)
			}
			velocity, velocitySet, err := parseOptionalFloat(mvj.Velocity)
			if err != nil {
				return nil, fmt.Errorf("siri: parse soap Velocity: %w", err)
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
					return nil, fmt.Errorf("siri: parse soap Latitude: %w", latErr)
				}
				lon, lonSet, lonErr := parseOptionalFloat(mvj.VehicleLocation.Longitude)
				if lonErr != nil {
					return nil, fmt.Errorf("siri: parse soap Longitude: %w", lonErr)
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
