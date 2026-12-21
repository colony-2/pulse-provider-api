package plugin

import (
	"unicode/utf8"

	packages "github.com/colony-2/c2j-packages"
	api "github.com/colony-2/pulse-provider-api"
	"github.com/colony-2/pulse-provider-api/plugin/internal/wire"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

const maxPackageAdviceWork = 4 << 20

func fitPackageAdvice(req *wire.SubmitRequest, launches []api.Launch, limit int) {
	remaining := limit - proto.Size(req)
	work := min(limit, maxPackageAdviceWork)
	for index, launch := range launches {
		if remaining <= 0 || work == 0 {
			break
		}
		if launch.Packages == nil {
			continue
		}
		adviceSize, ok := packageAdviceJSONSize(launch.Packages, remaining, &work)
		if !ok {
			continue
		}
		wireLaunch := req.Launches[index]
		bareSize := proto.Size(wireLaunch)
		bareEnvelope := protowire.SizeBytes(bareSize)
		if protowire.SizeBytes(bareSize+protowire.SizeTag(7)+protowire.SizeBytes(adviceSize))-bareEnvelope > remaining {
			continue
		}
		payload, err := packages.EncodeAdvice(launch.Packages)
		if err != nil || len(payload) == 0 || len(payload) > remaining {
			continue
		}
		wireLaunch.Packages = payload
		added := protowire.SizeBytes(proto.Size(wireLaunch)) - bareEnvelope
		if added > remaining {
			wireLaunch.Packages = nil
			continue
		}
		remaining -= added
	}
}

func packageAdviceJSONSize(block *packages.Block, budget int, work *int) (int, bool) {
	if block == nil || budget < len(`{}`) || *work == 0 {
		return 0, false
	}
	*work--
	left := budget - len(`{}`)
	if len(block.Refs) != 0 {
		left = subtractJSONArraySize(block.Refs, left-len(`"refs":`), work)
		if left < 0 {
			return 0, false
		}
	}
	if block.Python != nil {
		python := block.Python
		if len(block.Refs) != 0 {
			left--
		}
		left -= len(`"python":{"dependencies":}`)
		if python.RequiresPython != "" {
			left = subtractJSONContentSize(python.RequiresPython, left-len(`"requires-python":"",`), work)
			if left < 0 {
				return 0, false
			}
		}
		left = subtractJSONArraySize(python.Dependencies, left, work)
	}
	return budget - left, left >= 0
}

func subtractJSONArraySize(values []string, budget int, work *int) int {
	left := budget - len(`[]`)
	if left < 0 || len(values) > left/2 {
		return -1
	}
	left -= len(values)*2 + max(0, len(values)-1)
	for _, value := range values {
		left = subtractJSONContentSize(value, left, work)
		if left < 0 {
			return -1
		}
	}
	return left
}

func subtractJSONContentSize(value string, budget int, work *int) int {
	left := budget - len(value)
	if left < 0 || *work == 0 {
		return -1
	}
	*work--
	scan := min(len(value), *work)
	for index, char := range value[:scan] {
		switch char {
		case '"', '\\', '\b', '\f', '\n', '\r', '\t':
			left--
		case '<', '>', '&':
			left -= 5
		case '\u2028', '\u2029':
			left -= 3
		default:
			if char >= ' ' {
				continue
			}
			left -= 5
		}
		if left < 0 {
			*work -= index + utf8.RuneLen(char)
			return -1
		}
	}
	*work -= scan
	if scan < len(value) {
		return -1
	}
	return left
}
