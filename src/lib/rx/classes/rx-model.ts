import { Observable, combineLatest, map } from 'rxjs'
import { TypedProxy } from '../../utils/typed-proxy.js'
import { nil } from '../constants/nil.js'
import { RxAttribute } from './rx-attribute.class.js'
import type { RxModelOptions } from './rx-model.types.js'

export class RxModel<Attrs extends Record<PropertyKey, any>> {
  public readonly attributes = new TypedProxy<
    { [K in keyof Attrs]: RxAttribute<Attrs[K]> },
    { [K in keyof Attrs]?: RxAttribute<Attrs[K]> }
  >(
    {},
    {
      get(target, key: keyof Attrs) {
        target[key] ??= new RxAttribute()
      },
    },
  )

  #cachedRawValues?: WeakRef<{ [K in keyof Attrs]: Observable<Attrs[K] | nil> }>
  #cachedValues?: WeakRef<{ [K in keyof Attrs]: Observable<Attrs[K]> }>
  #cachedRawValue?: WeakRef<Observable<{ [K in keyof Attrs]: Attrs[K] | nil }>>
  #cachedValue?: WeakRef<Observable<Attrs>>

  constructor({ attributes = {} }: RxModelOptions<Attrs>) {
    this.attributes = attributes as {
      [K in keyof Attrs]: RxAttribute<Attrs[K]>
    }
  }

  get rawValues(): { [K in keyof Attrs]: Observable<Attrs[K] | nil> } {
    let rawValues = this.#cachedRawValues?.deref()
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
          console.log({ target, key, receiver, 'target[key]': target[key] })
          return target[key].rawValue
        },
      })
      this.#cachedRawValues = new WeakRef(rawValues)
    }
    return rawValues
  }

  get values(): { [K in keyof Attrs]: Observable<Attrs[K]> } {
    let values = this.#cachedValues?.deref()
    if (values === undefined) {
      values = new TypedProxy<
        { [K in keyof Attrs]: Observable<Attrs[K]> },
        typeof this.attributes
      >(this.attributes, {
        get(target, key: keyof Attrs): Observable<Attrs[typeof key]> {
          return target[key].value
        },
      })
      this.#cachedValues = new WeakRef(values)
    }
    return values
  }

  get rawValue(): Observable<{ [K in keyof Attrs]: Attrs[K] | nil }> {
    let rawValue = this.#cachedRawValue?.deref()
    if (rawValue === undefined) {
      rawValue = combineLatest(this.rawValues)
      this.#cachedRawValue = new WeakRef(rawValue)
    }
    return rawValue
  }

  get value(): Observable<Attrs> {
    let value = this.#cachedValue?.deref()
    if (value === undefined) {
      value = combineLatest(this.rawValues).pipe(
        map((rawValues) => {
          return Object.fromEntries(
            Object.entries(rawValues).filter(
              ([k, v]: [PropertyKey, Attrs[PropertyKey] | nil]) => v !== nil,
            ),
          )
        }),
      ) as Observable<Attrs>
      this.#cachedValue = new WeakRef(value)
    }
    return value
  }
}
