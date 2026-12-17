#ifndef FORGE_HANDLE_INTERNAL_H
#define FORGE_HANDLE_INTERNAL_H
#include "forge/handle.h"

enum { FR_HANDLE_PROCESS = FR_HANDLE_COMMAND + 1 };

/* Scheduler attachments can be released on a different thread. */
void *fr_handle_acquire(int64_t h, uint16_t kind);
void fr_handle_release(int64_t h);
#endif
