export type RxModelAttributeInput<Attrs extends Record<PropertyKey, any>> = {
  [K in keyof Attrs]?: Attrs[K]
}

export interface RxModelOptions<Attrs extends Record<PropertyKey, any>> {
  attributes?: RxModelAttributeInput<Attrs>
}
