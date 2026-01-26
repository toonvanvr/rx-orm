export interface TypedProxy {
  new <PublicInterface, Target extends object>(
    target: Target,
    handler: ProxyHandler<Target>,
  ): PublicInterface
}

export const TypedProxy = Proxy as TypedProxy
