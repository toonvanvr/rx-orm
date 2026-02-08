import { Observable, combineLatest, defaultIfEmpty, map, of } from 'rxjs'
import { TypedProxy } from '../../utils/typed-proxy.js'
import { nil } from '../constants/nil.js'
import { RxAttribute } from './rx-attribute.class.js'
import type { RxModelAttributeInput, RxModelOptions } from './rx-model.types.js'

export class RxModel<Attrs extends Record<PropertyKey, any>> {
  readonly #attributesTarget: { [K in keyof Attrs]?: RxAttribute<Attrs[K]> } =
    {}

  public readonly attributes = new TypedProxy<
    { [K in keyof Attrs]: RxAttribute<Attrs[K]> },
    { [K in keyof Attrs]?: RxAttribute<Attrs[K]> }
  >(this.#attributesTarget, {
    get(target, key: keyof Attrs) {
      if (target[key] !== undefined) {
        return target[key]
      }

      target[key] = new RxAttribute<Attrs[typeof key]>()
      return target[key]
    },
    set(target, key: keyof Attrs, value): boolean {
      if (value instanceof RxAttribute) {
        target[key] = value as RxAttribute<Attrs[typeof key]>
        return true
      }

      const attribute = target[key] ?? new RxAttribute<Attrs[typeof key]>()
      attribute.value = value as Attrs[typeof key]
      target[key] = attribute
      return true
    },
    ownKeys(target) {
      return Reflect.ownKeys(target).filter((key) => {
        const attribute = target[key as keyof Attrs]
        return attribute instanceof RxAttribute && !attribute.isTransient
      })
    },
  })

  #cachedRawValues$?: WeakRef<{
    [K in keyof Attrs]: Observable<Attrs[K] | nil>
  }>
  #cachedValues$?: WeakRef<{ [K in keyof Attrs]: Observable<Attrs[K]> }>
  #cachedRawValue$?: WeakRef<Observable<{ [K in keyof Attrs]: Attrs[K] | nil }>>
  #cachedValue$?: WeakRef<Observable<Attrs>>

  #cachedRawValues?: WeakRef<{ [K in keyof Attrs]: Attrs[K] | nil }>
  #cachedValues?: WeakRef<{ [K in keyof Attrs]: Attrs[K] }>

  constructor({ attributes = {} }: RxModelOptions<Attrs> = {}) {
    this.#assignAttributes(attributes)
  }

  #assignAttributes(attributes: RxModelAttributeInput<Attrs>) {
    for (const key of Reflect.ownKeys(attributes) as Array<keyof Attrs>) {
      const value = attributes[key]
      if (key in attributes) {
        const attribute = new RxAttribute<Attrs[typeof key]>()
        attribute.value = value as Attrs[typeof key]
        this.#attributesTarget[key] = attribute
      }
    }
  }

  get rawValues$(): { [K in keyof Attrs]: Observable<Attrs[K] | nil> } {
    let rawValues = this.#cachedRawValues$?.deref()
    if (rawValues === undefined) {
      rawValues = new TypedProxy<
        { [K in keyof Attrs]: Observable<Attrs[K]> },
        typeof this.attributes
      >(this.attributes, {
        get(
          target,
          key: keyof Attrs,
          receiver,
        ): Observable<Attrs[typeof key] | nil> {
          return target[key]?.rawValue$
        },
      })
      this.#cachedRawValues$ = new WeakRef(rawValues)
    }
    return rawValues
  }

  get values$(): { [K in keyof Attrs]: Observable<Attrs[K]> } {
    let values = this.#cachedValues$?.deref()
    if (values === undefined) {
      values = new TypedProxy<
        { [K in keyof Attrs]: Observable<Attrs[K]> },
        typeof this.attributes
      >(this.attributes, {
        get(target, key: keyof Attrs): Observable<Attrs[typeof key]> {
          return target[key]?.value$
        },
        set(target, key: keyof Attrs, value): boolean {
          target[key].value = value as Attrs[typeof key]
          return true
        },
      })
      this.#cachedValues$ = new WeakRef(values)
    }
    return values
  }

  get rawValue$(): Observable<{ [K in keyof Attrs]: Attrs[K] | nil }> {
    let rawValue = this.#cachedRawValue$?.deref()
    if (rawValue === undefined) {
      rawValue = combineLatest(this.rawValues$).pipe(
        defaultIfEmpty({} as { [K in keyof Attrs]: Attrs[K] | nil }),
      )
      this.#cachedRawValue$ = new WeakRef(rawValue)
    }
    return rawValue
  }

  get value$(): Observable<Attrs> {
    let value = this.#cachedValue$?.deref()
    if (value === undefined) {
      value = combineLatest(this.rawValues$).pipe(
        defaultIfEmpty({}),
        map((rawValues) => {
          return Object.fromEntries(
            Object.entries(rawValues).filter(
              ([k, v]: [PropertyKey, Attrs[PropertyKey] | nil]) => v !== nil,
            ),
          )
        }),
      ) as Observable<Attrs>
      this.#cachedValue$ = new WeakRef(value)
    }
    return value
  }

  get rawValues(): { [K in keyof Attrs]: Attrs[K] | nil } {
    let rawValues = this.#cachedRawValues?.deref()
    if (rawValues === undefined) {
      rawValues = new TypedProxy<
        { [K in keyof Attrs]: Attrs[K] | nil },
        typeof this.attributes
      >(this.attributes, {
        get(target, key: keyof Attrs) {
          return target[key]?.rawValue
        },
      })
      this.#cachedRawValues = new WeakRef(rawValues)
    }
    return rawValues
  }

  get values(): { [K in keyof Attrs]: Attrs[K] } {
    let values = this.#cachedValues?.deref()
    if (values === undefined) {
      values = new TypedProxy<
        { [K in keyof Attrs]: Attrs[K] },
        typeof this.attributes
      >(this.attributes, {
        get(target, key: keyof Attrs) {
          return target[key]?.value
        },
        set(target, key: keyof Attrs, value): boolean {
          target[key].value = value as Attrs[typeof key]
          return true
        },
      })
      this.#cachedValues = new WeakRef(values)
    }
    return values
  }

  get value(): Attrs {
    const rawValues = this.rawValues
    return Object.fromEntries(
      Reflect.ownKeys(rawValues)
        .map((key) => [key, rawValues[key as keyof Attrs]])
        .filter(([, v]) => v !== nil),
    ) as Attrs
  }

  set value(nextValue: Partial<Attrs>) {
    const keys = new Set<keyof Attrs>(
      Reflect.ownKeys(nextValue) as Array<keyof Attrs>,
    )

    for (const key of Reflect.ownKeys(this.#attributesTarget) as Array<
      keyof Attrs
    >) {
      if (!keys.has(key)) {
        this.#attributesTarget[key]?.clear()
      }
    }

    for (const key of keys) {
      const attribute = this.attributes[key]
      attribute.value = nextValue[key] as Attrs[typeof key]
    }
  }
}
