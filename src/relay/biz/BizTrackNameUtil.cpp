// SPDX-License-Identifier: MIT
#include "relay/biz/BizTrackNameUtil.h"

#include <algorithm>

namespace {

bool hasBizRoomAndMember(const FullTrackName& fullTrackName)
{
    const auto& path = fullTrackName.trackNamespace.trackNamespace;
    return path.size() >= 2 && !fullTrackName.trackName.empty() &&
           std::none_of(path.begin(), path.end(), [](const std::string& segment) { return segment.empty(); });
}

}  // namespace

std::optional<std::vector<std::string>> bizRoomPath(const FullTrackName& fullTrackName)
{
    if (!hasBizRoomAndMember(fullTrackName)) {
        return std::nullopt;
    }
    const auto& path = fullTrackName.trackNamespace.trackNamespace;
    return std::vector<std::string>(path.begin(), path.end() - 1);
}
