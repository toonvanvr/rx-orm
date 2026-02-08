import { BehaviorSubject, filter, map, Observable, share } from 'rxjs'
import { nil } from '../constants/nil.js'
import { isNotNil } from '../constants/nil.utils.js'

export class RxAttribute<T> {
  readonly #value = new BehaviorSubject<T | nil>(nil)
  readonly #dirty = new BehaviorSubject<boolean | nil>(nil)
  #isTransient = true

  constructor(value?: T) {
    if (value !== undefined && value !== nil) {
      this.value = value
    }
  }

  get isTransient(): boolean {
    return this.#isTransient
  }

  #cachedRawValue?: WeakRef<Observable<T | nil>>
  #cachedValue?: WeakRef<Observable<T>>
  #cachedDirty?: WeakRef<Observable<boolean>>
  #cachedIsSet?: WeakRef<Observable<boolean>>

  get rawValue$(): Observable<T | nil> {
    let value = this.#cachedRawValue?.deref()
    if (value === undefined) {
      value = this.#value.asObservable()
      this.#cachedRawValue = new WeakRef(value)
    }
    return value
  }

  get value$(): Observable<T> {
    let value = this.#cachedValue?.deref()
    if (value === undefined) {
      value = this.#value.pipe(filter(isNotNil), share())
      this.#cachedValue = new WeakRef(value)
    }
    return value
  }

  get dirty$(): Observable<boolean> {
    let dirty = this.#cachedDirty?.deref()
    if (dirty === undefined) {
      dirty = this.#dirty.pipe(filter(isNotNil), share())
      this.#cachedDirty = new WeakRef(dirty)
    }
    return dirty
  }

  get isSet$(): Observable<boolean> {
    let isSet = this.#cachedIsSet?.deref()
    if (isSet === undefined) {
      isSet = this.#value.pipe(map(isNotNil), share())
      this.#cachedIsSet = new WeakRef(isSet)
    }
    return isSet
  }

  get rawValue(): T | nil {
    return this.#value.getValue()
  }

  get value(): T {
    const val = this.#value.getValue()
    if (val === nil) {
      throw new Error('Attribute value is not set')
    } else {
      this.#isTransient = false // TODO: necessary?
      return val
    }
  }

  set value(value: T) {
    this.#isTransient = false
    this.#value.next(value)
  }

  clear(): void {
    this.#value.next(nil)
  }
}
