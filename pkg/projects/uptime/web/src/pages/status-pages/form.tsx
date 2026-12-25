// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { useState, type FormEvent } from 'react'
import { useNavigate, useParams } from '@tanstack/react-router'
import {
  useCreateStatusPage,
  useStatusPage,
  useUpdateStatusPage,
} from '@/hooks/use-status-pages'
import { useLiveMonitors } from '@/store/realtime'
import { errorMessage, rethrowUnrecorded } from '@/lib/errors'
import type { StatusPage, StatusPageInput } from '@/lib/types'
import { Button, Card, CardContent, Input, Loading, SectionHeader } from '@reifydb/ui'

function slugify(value: string): string {
  return value
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, '-')
    .replace(/^-+|-+$/g, '')
    .slice(0, 64)
}

function StatusPageForm({
  page,
  submitting,
  submitError,
  onSubmit,
}: {
  page?: StatusPage
  submitting: boolean
  submitError: string | null
  onSubmit: (input: StatusPageInput) => void
}) {
  const { data: monitors } = useLiveMonitors()
  const [title, setTitle] = useState(page?.title ?? '')
  const [slug, setSlug] = useState(page?.slug ?? '')
  const [slugTouched, setSlugTouched] = useState(page != null)
  const [selected, setSelected] = useState<Set<string>>(
    () => new Set(page?.monitor_ids ?? []),
  )
  const [validationError, setValidationError] = useState<string | null>(null)

  function set_title(value: string) {
    setTitle(value)
    if (!slugTouched) setSlug(slugify(value))
  }

  function toggle(id: string) {
    setSelected((prev) => {
      const next = new Set(prev)
      if (next.has(id)) {
        next.delete(id)
      } else {
        next.add(id)
      }
      return next
    })
  }

  function submit(e: FormEvent) {
    e.preventDefault()
    if (title.trim().length === 0) {
      setValidationError('Title is required')
      return
    }
    if (!/^[a-z0-9][a-z0-9-]*$/.test(slug)) {
      setValidationError('Slug must contain only lowercase letters, digits, and hyphens')
      return
    }
    if (selected.size === 0) {
      setValidationError('Select at least one monitor')
      return
    }
    setValidationError(null)
    onSubmit({ title: title.trim(), slug, monitor_ids: [...selected] })
  }

  const error = validationError ?? submitError
  const missing = monitors == null ? [] : [...selected].filter((id) => !monitors.some((m) => m.id === id))

  return (
    <Card>
      <CardContent>
        <form onSubmit={submit} className="space-y-4 max-w-xl">
          <Input
            id="title"
            label="Title"
            value={title}
            onChange={(e) => set_title(e.target.value)}
            placeholder="My Service Status"
            required
          />
          <div className="space-y-2">
            <Input
              id="slug"
              label="Slug"
              value={slug}
              onChange={(e) => {
                setSlugTouched(true)
                setSlug(e.target.value)
              }}
              placeholder="my-service"
              required
            />
            <p className="text-xs text-text-muted">
              Public URL: /status/{slug || 'my-service'}
            </p>
          </div>
          <div className="flex flex-col gap-1.5">
            <span className="text-sm font-medium text-text-secondary">Monitors</span>
            <div className="border border-border-default divide-y divide-border-default max-h-64 overflow-auto bg-bg-secondary">
              {(monitors ?? []).map((m) => (
                <label
                  key={m.id}
                  className="flex items-center gap-3 px-3 py-2 text-sm cursor-pointer hover:bg-bg-tertiary"
                >
                  <input
                    type="checkbox"
                    className="accent-action"
                    checked={selected.has(m.id)}
                    onChange={() => toggle(m.id)}
                  />
                  <span className="font-medium">{m.name}</span>
                  <span className="text-text-muted text-xs truncate">{m.target}</span>
                </label>
              ))}
              {missing.map((id) => (
                <div key={id} className="flex items-center gap-3 px-3 py-2 text-sm">
                  <span className="font-medium text-status-error">Deleted monitor</span>
                  <span className="text-text-muted text-xs truncate">{id}</span>
                  <Button type="button" variant="ghost" size="sm" className="ml-auto" onClick={() => toggle(id)}>
                    Remove
                  </Button>
                </div>
              ))}
              {(monitors ?? []).length === 0 && (
                <p className="px-3 py-4 text-sm text-text-muted">
                  No monitors available. Create a monitor first.
                </p>
              )}
            </div>
          </div>

          {error != null && <p className="text-sm text-status-error">{error}</p>}

          <Button type="submit" disabled={submitting}>
            {submitting ? 'Saving...' : page != null ? 'Save changes' : 'Create status page'}
          </Button>
        </form>
      </CardContent>
    </Card>
  )
}

export function StatusPageNewPage() {
  const navigate = useNavigate()
  const { data: monitors, error: monitorsError } = useLiveMonitors()
  const { create, isPending, error } = useCreateStatusPage()

  if (monitorsError != null) {
    return <p className="text-sm text-status-error">Failed to load monitors: {errorMessage(monitorsError)}</p>
  }
  if (monitors == null) return <Loading />

  return (
    <div className="space-y-6">
      <SectionHeader size="app" title="New status page" />
      <StatusPageForm
        submitting={isPending}
        submitError={error == null ? null : errorMessage(error)}
        onSubmit={(input) =>
          void create(input).then(() => navigate({ to: '/status-pages' }), rethrowUnrecorded)
        }
      />
    </div>
  )
}

export function StatusPageEditPage() {
  const { pageId } = useParams({ strict: false }) as { pageId: string }
  const navigate = useNavigate()
  const { data: page, isLoading, error } = useStatusPage(pageId)
  const { data: monitors, error: monitorsError } = useLiveMonitors()
  const { update, isPending, error: updateError } = useUpdateStatusPage(pageId)

  if (monitorsError != null) {
    return <p className="text-sm text-status-error">Failed to load monitors: {errorMessage(monitorsError)}</p>
  }
  if (isLoading || monitors == null) return <Loading />
  if (error != null || page == null) {
    return <p className="text-sm text-status-error">Status page not found</p>
  }

  return (
    <div className="space-y-6">
      <SectionHeader size="app" title={`Edit ${page.title}`} />
      <StatusPageForm
        page={page}
        submitting={isPending}
        submitError={updateError == null ? null : errorMessage(updateError)}
        onSubmit={(input) =>
          void update(input).then(() => navigate({ to: '/status-pages' }), rethrowUnrecorded)
        }
      />
    </div>
  )
}
