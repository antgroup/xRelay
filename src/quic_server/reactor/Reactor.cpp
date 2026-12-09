// SPDX-License-Identifier: MIT
#include "Reactor.h"

#if defined(__unix__) || defined(__unix)
#include "ReactorLinux.h"
#endif

Reactor* Reactor::create()
{
#if defined(__unix__) || defined(__unix)
    return new ReactorLinux();
#else
    return nullptr;
#endif
}