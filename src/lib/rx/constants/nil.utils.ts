import { nil } from './nil.js'

export function isNil<T>(value: T | nil): value is nil {
  return value === nil
}

export function isNotNil<T>(value: T | nil): value is T {
  return value !== nil
}
