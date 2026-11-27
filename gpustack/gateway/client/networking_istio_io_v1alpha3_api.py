from enum import Enum
from kubernetes_asyncio import client
from kubernetes_asyncio.client import V1ObjectMeta
from typing import List, Optional, Dict, Any
from pydantic import BaseModel, Field

# --- McpBridge Data Structures (Pydantic) ---

GROUP = "networking.istio.io"
VERSION = "v1alpha3"
PLURAL = "envoyfilters"


class ApplyToStringEnum(str, Enum):
    INVALID = "INVALID"
    LISTENER = "LISTENER"
    FILTER_CHAIN = "FILTER_CHAIN"
    NETWORK_FILTER = "NETWORK_FILTER"
    HTTP_FILTER = "HTTP_FILTER"
    ROUTE_CONFIGURATION = "ROUTE_CONFIGURATION"
    VIRTUAL_HOST = "VIRTUAL_HOST"
    HTTP_ROUTE = "HTTP_ROUTE"
    CLUSTER = "CLUSTER"
    EXTENSION_CONFIG = "EXTENSION_CONFIG"
    BOOTSTRAP = "BOOTSTRAP"
    LISTENER_FILTER = "LISTENER_FILTER"


class MatchContextEnum(str, Enum):
    ANY = "ANY"
    SIDECAR_INBOUND = "SIDECAR_INBOUND"
    SIDECAR_OUTBOUND = "SIDECAR_OUTBOUND"
    GATEWAY = "GATEWAY"


class OperationStringEnum(str, Enum):
    INVALID = "INVALID"
    MERGE = "MERGE"
    ADD = "ADD"
    REMOVE = "REMOVE"
    INSERT_BEFORE = "INSERT_BEFORE"
    INSERT_AFTER = "INSERT_AFTER"
    INSERT_FIRST = "INSERT_FIRST"
    REPLACE = "REPLACE"


class PatchFilterClassEnum(str, Enum):
    UNSPECIFIED = "UNSPECIFIED"
    AUTHN = "AUTHN"
    AUTHZ = "AUTHZ"
    STATS = "STATS"


class RouteActionEnum(str, Enum):
    ANY = "ANY"
    ROUTE = "ROUTE"
    REDIRECT = "REDIRECT"
    DIRECT_RESPONSE = "DIRECT_RESPONSE"


class WorkloadSelector(BaseModel):
    labels: Optional[Dict[str, str]] = Field(default_factory=dict)


class PolicyTargetReference(BaseModel):
    group: str
    kind: str
    name: str
    namespace: str = ""


class ProxyMatch(BaseModel):
    proxyVersion: Optional[str] = None
    metadata: Optional[Dict[str, Any]] = None


class ListenerMatch(BaseModel):
    portNumber: Optional[int] = None
    portName: Optional[str] = None
    filterChain: Optional[Dict[str, Any]] = None
    listenerFilter: Optional[str] = None
    name: Optional[str] = None


class VirtualHostMatchRoute(BaseModel):
    name: Optional[str] = None
    action: Optional[RouteActionEnum] = None


class VirtualHostMatch(BaseModel):
    name: Optional[str] = None
    domainName: Optional[str] = None
    route: Optional[VirtualHostMatchRoute] = None


class RouteConfigurationMatch(BaseModel):
    portNumber: Optional[int] = None
    portName: Optional[str] = None
    gateway: Optional[str] = None
    vhost: Optional[VirtualHostMatch] = None
    name: Optional[str] = None


class ClusterMatch(BaseModel):
    portNumber: Optional[int] = None
    service: Optional[str] = None
    subset: Optional[str] = None
    name: Optional[str] = None


class MatchObjectType(BaseModel):
    listener: Optional[ListenerMatch] = None
    routeConfiguration: Optional[RouteConfigurationMatch] = None
    cluster: Optional[ClusterMatch] = None


class EnvoyConfigObjectMatch(MatchObjectType):
    context: MatchContextEnum
    proxy: Optional[ProxyMatch] = None


class Patch(BaseModel):
    operation: OperationStringEnum
    value: Optional[Dict[str, Any]] = None
    filterClass: Optional[PatchFilterClassEnum] = None


class EnvoyConfigPatchObject(BaseModel):
    applyTo: ApplyToStringEnum
    match: Optional[EnvoyConfigObjectMatch] = None
    patch: Optional[Patch] = None


class EnvoyFilterSpec(BaseModel):
    workloadSelector: Optional[WorkloadSelector] = None
    targetRefs: Optional[List[PolicyTargetReference]] = None
    configPatches: Optional[List[EnvoyConfigPatchObject]] = None
    priority: Optional[int] = None


class EnvoyFilter(BaseModel):
    apiVersion: str = f"{GROUP}/{VERSION}"
    kind: str = "EnvoyFilter"
    metadata: Optional[Dict[str, Any]] = Field(default_factory=dict)
    spec: Optional[EnvoyFilterSpec] = None

    def parse_metadata(self) -> V1ObjectMeta:
        """
        Parse the metadata dictionary into a V1ObjectMeta object.
        """
        return V1ObjectMeta(**self.metadata) if self.metadata else V1ObjectMeta()


class NetworkingIstioIoV1Alpha3Api:
    def __init__(self, api_client: client.ApiClient):
        self.custom_api = client.CustomObjectsApi(api_client)

    async def edit_envoyfilter(
        self, namespace: str, name: str, body: EnvoyFilter
    ) -> Dict[str, Any]:
        """Edit (replace) a EnvoyFilter resource."""
        return await self.custom_api.replace_namespaced_custom_object(
            GROUP,
            VERSION,
            namespace,
            PLURAL,
            name,
            (
                body.model_dump(by_alias=True, exclude_none=True)
                if isinstance(body, EnvoyFilter)
                else body
            ),
        )

    async def create_envoyfilter(
        self, namespace: str, body: EnvoyFilter
    ) -> Dict[str, Any]:
        """Create a EnvoyFilter resource in the given namespace."""
        return await self.custom_api.create_namespaced_custom_object(
            GROUP,
            VERSION,
            namespace,
            PLURAL,
            (
                body.model_dump(by_alias=True, exclude_none=True)
                if isinstance(body, EnvoyFilter)
                else body
            ),
        )

    async def get_envoyfilter(self, namespace: str, name: str) -> Dict[str, Any]:
        """Get a EnvoyFilter resource by name."""
        return await self.custom_api.get_namespaced_custom_object(
            GROUP, VERSION, namespace, PLURAL, name
        )

    async def list_envoyfilters(
        self, namespace: str, label_selector: Optional[str] = None
    ) -> Dict[str, Any]:
        """List all EnvoyFilter resources in the given namespace."""
        return await self.custom_api.list_namespaced_custom_object(
            GROUP, VERSION, namespace, PLURAL, label_selector=label_selector
        )

    async def patch_envoyfilter(
        self, namespace: str, name: str, body: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Patch a EnvoyFilter resource."""
        return await self.custom_api.patch_namespaced_custom_object(
            GROUP, VERSION, namespace, PLURAL, name, body
        )

    async def delete_envoyfilter(
        self, namespace: str, name: str, body: Optional[Dict[str, Any]] = None
    ) -> Dict[str, Any]:
        """Delete a EnvoyFilter resource."""
        return await self.custom_api.delete_namespaced_custom_object(
            GROUP, VERSION, namespace, PLURAL, name, body=body
        )


# The redirect budget a route gets when it carries no LB policy section.
# A backstop only: the LB plugin ends an exhausted request itself (its
# budgets ride the matchRule), and this bounds the loop when upstreams keep
# answering with redirectable statuses.
DEFAULT_MAX_INTERNAL_REDIRECTS = 10

# Response header the LB plugin sets on its OWN rejection: "this request is
# final, do not re-enter". The value is the verdict; gpustack-lb's reject.go
# and this tuple must agree -- the redirect predicate below enumerates the
# values rather than matching "header present", because the TypedStruct path
# this config travels drops the empty google_re2 message a presence regex
# needs (the gateway NACKs it: "engine_type is required").
# The plugin's third verdict, "pin_miss", belongs to video pins written by the
# generic proxy router; a route gpustack renders never carries one, and that
# verdict goes to the video work rather than here.
LB_REJECTION_HEADER = "x-gpustack-lb-reject"
LB_REJECTION_REASONS = ("no_candidate", "max_inflight")


def get_4xx_5xx_fallback_value(
    ingress_name: str,
    fallback_header: str = "x-higress-fallback-from",
    extra_req_headers: Optional[Dict[str, str]] = None,
    include_response_headers: bool = True,
    max_internal_redirects: Optional[int] = None,
) -> Dict[str, Any]:
    response_headers = [
        {
            "append": False,
            "header": {"key": fallback_header, "value": ingress_name},
        }
    ]
    request_headers = response_headers.copy()
    if extra_req_headers:
        for key, value in extra_req_headers.items():
            request_headers.append(
                {
                    "append": False,
                    "header": {"key": key, "value": value},
                }
            )

    redirect_policy = {
        "keep_original_response_code": False,
        # A backstop against loops, not the mechanism: a dead end
        # terminates on the plugin's first rejection and the number of
        # passes is bounded by the plugin's re-selection budgets. The LB
        # reconciler sizes it per route as 1 + the two budgets.
        "max_internal_redirects": (
            DEFAULT_MAX_INTERNAL_REDIRECTS
            if max_internal_redirects is None
            else max_internal_redirects
        ),
        # Deliberately false. Only_redirect_upstream_code sounds like the
        # right switch for "leave the LB plugin's own rejection alone", but a
        # candidate whose endpoint is down (UC/UF) or times out (UT) yields an
        # Envoy-synthesised 503/504 as well -- and those MUST still re-select.
        # Measured with it true: a route pinned to a dead port with a healthy
        # fallback returned Envoy's bare 503 to the client, no redirect at
        # all. The plugin's rejection is singled out by header instead, in
        # the predicate below.
        "only_redirect_upstream_code": False,
        "request_headers_to_add": request_headers,
        "use_original_request_body": True,
        "use_original_request_uri": True,
    }
    # The marker on the RESPONSE side leaks the internal-redirect state to
    # the client (it lands on the final response whenever a redirect fired).
    # Consumers (the fallback ingress matcher, gpustack-lb's re-selection)
    # only ever read the REQUEST-side header, so callers driving the LB
    # re-selection path pass include_response_headers=False.
    if include_response_headers:
        redirect_policy["response_headers_to_add"] = response_headers

    action = {
        "name": "action",
        "typed_config": {
            "@type": "type.googleapis.com/udpa.type.v1.TypedStruct",
            "type_url": "type.googleapis.com/envoy.extensions.http.custom_response.redirect_policy.v3.RedirectPolicy",
            "value": redirect_policy,
        },
    }

    def predicate_response_code(code_class: str) -> Dict[str, Any]:
        return {
            "single_predicate": {
                "input": {
                    "name": f"{code_class}_response",
                    "typed_config": {
                        "@type": "type.googleapis.com/envoy.type.matcher.v3.HttpResponseStatusCodeClassMatchInput"
                    },
                },
                "value_match": {"exact": code_class},
            }
        }

    # The LB plugin's own rejection carries LB_REJECTION_HEADER with one of
    # LB_REJECTION_REASONS; every other 4xx/5xx -- upstream errors, connection
    # failures, timeouts -- re-enters the route so re-selection can find a
    # healthy peer.
    def predicate_lb_rejection(reason: str) -> Dict[str, Any]:
        return {
            "single_predicate": {
                "input": {
                    "name": f"lb_{reason}",
                    "typed_config": {
                        "@type": "type.googleapis.com/envoy.type.matcher.v3.HttpResponseHeaderMatchInput",
                        "header_name": LB_REJECTION_HEADER,
                    },
                },
                "value_match": {"exact": reason},
            }
        }

    # matcher
    matcher = {
        "on_match": {"action": action},
        "predicate": {
            "and_matcher": {
                "predicate": [
                    {
                        "or_matcher": {
                            "predicate": [
                                predicate_response_code("4xx"),
                                predicate_response_code("5xx"),
                            ]
                        }
                    },
                    {
                        "not_matcher": {
                            "or_matcher": {
                                "predicate": [
                                    predicate_lb_rejection(reason)
                                    for reason in LB_REJECTION_REASONS
                                ]
                            }
                        }
                    },
                ]
            }
        },
    }

    # custom_response_matcher
    custom_response_matcher = {"matcher_list": {"matchers": [matcher]}}

    typed_per_filter_config = {
        "typed_per_filter_config": {
            "envoy.filters.http.custom_response": {
                "@type": "type.googleapis.com/udpa.type.v1.TypedStruct",
                "type_url": "type.googleapis.com/envoy.extensions.filters.http.custom_response.v3.CustomResponse",
                "value": {"custom_response_matcher": custom_response_matcher},
            }
        }
    }
    return typed_per_filter_config


def get_ingress_fallback_envoyfilter(
    ingress_name: str,
    namespace: str,
    fallback_header: str = "x-higress-fallback-from",
    labels: Optional[Dict[str, str]] = None,
    extra_req_headers: Optional[Dict[str, str]] = None,
    include_response_headers: bool = True,
    max_internal_redirects: Optional[int] = None,
) -> EnvoyFilter:
    object_match = EnvoyConfigObjectMatch(
        context=MatchContextEnum.GATEWAY,
        routeConfiguration=RouteConfigurationMatch(
            vhost=VirtualHostMatch(
                route=VirtualHostMatchRoute(
                    name=ingress_name,
                ),
            ),
        ),
    )
    envoyfilter = EnvoyFilter(
        metadata={
            "name": ingress_name,
            "namespace": namespace,
            "labels": labels or {},
        },
        spec=EnvoyFilterSpec(
            configPatches=[
                EnvoyConfigPatchObject(
                    applyTo=ApplyToStringEnum.HTTP_ROUTE,
                    match=object_match,
                    patch=Patch(
                        operation=OperationStringEnum.MERGE,
                        value=get_4xx_5xx_fallback_value(
                            ingress_name,
                            fallback_header,
                            extra_req_headers,
                            include_response_headers=include_response_headers,
                            max_internal_redirects=max_internal_redirects,
                        ),
                    ),
                )
            ]
        ),
    )
    return envoyfilter
