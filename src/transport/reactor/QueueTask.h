// SPDX-License-Identifier: MIT
#pragma once

#include <utility>

// All producers sharing a transport Reactor queue transfer a QueueTask*.
struct QueueTask
{
    virtual ~QueueTask() = default;
    virtual void run() = 0;

    template <class Operation>
    static QueueTask* create(Operation operation)
    {
        struct Task final : QueueTask
        {
            explicit Task(Operation&& op) : operation(std::move(op)) {}
            void run() override
            {
                operation();
            }

            Operation operation;
        };
        return new Task(std::move(operation));
    }

    enum class Drive { Immediate, None, Receive };
    Drive drive = Drive::Immediate;
};
