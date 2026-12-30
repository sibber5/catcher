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
	ExpectedArrivalTime      string
	AimedArrivalTime         string
	Lat                      float64
	Lon                      float64
	Bearing                  float64
	Velocity                 float64
	HasLocation              bool
}

type flexFloat struct {
	val float64
	set bool
}

func (f *flexFloat) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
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
	return v, true, nil
}

type jsonSIRIDocument struct {
	Siri struct {
		ServiceDelivery struct {
			StopMonitoringDelivery []struct {
				MonitoredStopVisit []struct {
					MonitoredVehicleJourney jsonMonitoredVehicleJourney `json:"MonitoredVehicleJourney"`
				} `json:"MonitoredStopVisit"`
			} `json:"StopMonitoringDelivery"`
		} `json:"ServiceDelivery"`
	} `json:"Siri"`
}

type jsonMonitoredVehicleJourney struct {
	LineRef                  string `json:"LineRef"`
	OperatorRef              string `json:"OperatorRef"`
	VehicleRef               string `json:"VehicleRef"`
	OriginAimedDepartureTime string `json:"OriginAimedDepartureTime"`
	FramedVehicleJourneyRef  struct {
		DataFrameRef           string `json:"DataFrameRef"`
		DatedVehicleJourneyRef string `json:"DatedVehicleJourneyRef"`
	} `json:"FramedVehicleJourneyRef"`
	VehicleLocation *struct {
		Latitude  flexFloat `json:"Latitude"`
		Longitude flexFloat `json:"Longitude"`
	} `json:"VehicleLocation"`
	Bearing       flexFloat `json:"Bearing"`
	Velocity      flexFloat `json:"Velocity"`
	MonitoredCall struct {
		StopPointRef        string `json:"StopPointRef"`
		AimedArrivalTime    string `json:"AimedArrivalTime"`
		ExpectedArrivalTime string `json:"ExpectedArrivalTime"`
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

	deliveries := doc.Siri.ServiceDelivery.StopMonitoringDelivery
	total := 0
	for _, d := range deliveries {
		total += len(d.MonitoredStopVisit)
	}

	visits := make([]Visit, 0, total)
	for _, d := range deliveries {
		for _, item := range d.MonitoredStopVisit {
			mvj := item.MonitoredVehicleJourney
			v := Visit{
				LineRef:                  mvj.LineRef,
				OperatorRef:              mvj.OperatorRef,
				VehicleRef:               mvj.VehicleRef,
				DataFrameRef:             mvj.FramedVehicleJourneyRef.DataFrameRef,
				DatedVehicleJourneyRef:   mvj.FramedVehicleJourneyRef.DatedVehicleJourneyRef,
				OriginAimedDepartureTime: mvj.OriginAimedDepartureTime,
				StopPointRef:             mvj.MonitoredCall.StopPointRef,
				ExpectedArrivalTime:      mvj.MonitoredCall.ExpectedArrivalTime,
				AimedArrivalTime:         mvj.MonitoredCall.AimedArrivalTime,
				Bearing:                  mvj.Bearing.val,
				Velocity:                 mvj.Velocity.val,
			}
			if mvj.VehicleLocation != nil && mvj.VehicleLocation.Latitude.set && mvj.VehicleLocation.Longitude.set {
				v.Lat = mvj.VehicleLocation.Latitude.val
				v.Lon = mvj.VehicleLocation.Longitude.val
				v.HasLocation = true
			}
			visits = append(visits, v)
		}
	}
	return visits, nil
}

type xmlSOAPFault struct {
	FaultCode   string `xml:"faultcode"`
	FaultString string `xml:"faultstring"`
	Reason      struct {
		Text string `xml:"Text"`
	} `xml:"Reason"`
}

type xmlSOAPErrorCondition struct {
	Description string `xml:"Description"`
	ErrorText   string `xml:"ErrorText"`
	OtherError  *struct {
		ErrorText string `xml:"ErrorText"`
	} `xml:"OtherError"`
}

type xmlSOAPResponseEnvelope struct {
	Body struct {
		Fault                     *xmlSOAPFault `xml:"Fault"`
		GetStopMonitoringResponse struct {
			Status         string                 `xml:"Status"`
			ErrorCondition *xmlSOAPErrorCondition `xml:"ErrorCondition"`
			Answer         struct {
				Status                 string                 `xml:"Status"`
				ErrorCondition         *xmlSOAPErrorCondition `xml:"ErrorCondition"`
				StopMonitoringDelivery []struct {
					Status             string                 `xml:"Status"`
					ErrorCondition     *xmlSOAPErrorCondition `xml:"ErrorCondition"`
					MonitoredStopVisit []struct {
						MonitoredVehicleJourney xmlMonitoredVehicleJourney `xml:"MonitoredVehicleJourney"`
					} `xml:"MonitoredStopVisit"`
				} `xml:"StopMonitoringDelivery"`
			} `xml:"Answer"`
		} `xml:"GetStopMonitoringResponse"`
	} `xml:"Body"`
}

func safeSOAPErrorText(raw string) string {
	const maxLen = 256
	safe := netbind.SafeError(errors.New(strings.TrimSpace(raw)))
	if len(safe) <= maxLen {
		return safe
	}
	cut := maxLen
	for cut > 0 && !utf8.RuneStart(safe[cut]) {
		cut--
	}
	return safe[:cut]
}

func soapErrorConditionMessage(ec *xmlSOAPErrorCondition) string {
	if msg := strings.TrimSpace(ec.Description); msg != "" {
		return safeSOAPErrorText(msg)
	}
	if msg := strings.TrimSpace(ec.ErrorText); msg != "" {
		return safeSOAPErrorText(msg)
	}
	if ec.OtherError != nil {
		if msg := strings.TrimSpace(ec.OtherError.ErrorText); msg != "" {
			return safeSOAPErrorText(msg)
		}
	}
	return ""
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
		StopPointRef        string `xml:"StopPointRef"`
		AimedArrivalTime    string `xml:"AimedArrivalTime"`
		ExpectedArrivalTime string `xml:"ExpectedArrivalTime"`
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
		msg := strings.TrimSpace(fault.FaultString)
		if msg == "" {
			msg = strings.TrimSpace(fault.Reason.Text)
		}
		if msg != "" {
			return nil, fmt.Errorf("siri: soap fault: %s", safeSOAPErrorText(msg))
		}
		return nil, errors.New("siri: soap fault returned")
	}

	resp := doc.Body.GetStopMonitoringResponse
	if ec := resp.ErrorCondition; ec != nil {
		if msg := soapErrorConditionMessage(ec); msg != "" {
			return nil, fmt.Errorf("siri: soap error condition: %s", msg)
		}
		return nil, errors.New("siri: soap error condition returned")
	}
	if strings.EqualFold(strings.TrimSpace(resp.Status), "false") {
		return nil, errors.New("siri: soap response status is false")
	}

	answer := resp.Answer
	if ec := answer.ErrorCondition; ec != nil {
		if msg := soapErrorConditionMessage(ec); msg != "" {
			return nil, fmt.Errorf("siri: soap error condition: %s", msg)
		}
		return nil, errors.New("siri: soap error condition returned")
	}
	if strings.EqualFold(strings.TrimSpace(answer.Status), "false") {
		return nil, errors.New("siri: soap answer status is false")
	}

	deliveries := answer.StopMonitoringDelivery
	total := 0
	for _, d := range deliveries {
		if ec := d.ErrorCondition; ec != nil {
			if msg := soapErrorConditionMessage(ec); msg != "" {
				return nil, fmt.Errorf("siri: soap error condition: %s", msg)
			}
			return nil, errors.New("siri: soap error condition returned")
		}
		if strings.EqualFold(strings.TrimSpace(d.Status), "false") {
			return nil, errors.New("siri: soap stop monitoring delivery status is false")
		}
		total += len(d.MonitoredStopVisit)
	}

	visits := make([]Visit, 0, total)
	for _, d := range deliveries {
		for _, item := range d.MonitoredStopVisit {
			mvj := item.MonitoredVehicleJourney
			bearing, _, err := parseOptionalFloat(mvj.Bearing)
			if err != nil {
				return nil, fmt.Errorf("siri: parse soap Bearing: %w", err)
			}
			velocity, _, err := parseOptionalFloat(mvj.Velocity)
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
				ExpectedArrivalTime:      strings.TrimSpace(mvj.MonitoredCall.ExpectedArrivalTime),
				AimedArrivalTime:         strings.TrimSpace(mvj.MonitoredCall.AimedArrivalTime),
				Bearing:                  bearing,
				Velocity:                 velocity,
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
				if latSet && lonSet {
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
