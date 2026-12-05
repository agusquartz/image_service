[← Back to README](../README.md)

# Tenant Partitioning Behind a File Infrastructure Instance

## Two different boundaries

File Infrastructure is designed to be deployed as one instance per customer or
operating organization. This keeps its API key, storage credentials, settings,
and application failure boundary dedicated to that deployment.

That deployment can still be used by an ERP or other application that serves
many of its own tenants. The application may assign one or more namespaces to
each tenant and include the selected namespace in requests to File Infrastructure.
This is a logical partitioning convention provided by the application; File
Infrastructure does not treat namespaces as tenant identities or authorization
boundaries.

## Example namespace scheme

The application should resolve the authenticated user's tenant on its backend
and look up the namespace assigned to that tenant and content category. One
namespace can hold all of a tenant's resources, or separate namespaces can be
assigned to categories such as products and user profiles.

For a single-namespace scheme, the application can use a lowercase UUID encoded
as 32 hexadecimal characters:

```text
ERP tenant UUID: 4bd40b2d-a5ca-4e3b-91b7-6308e8d1d621
File Infrastructure namespace: 4bd40b2da5ca4e3b91b76308e8d1d621
```

This exactly uses the current 32-character namespace limit. Namespace values
may contain lowercase ASCII letters, digits, hyphens, or underscores. With
this scheme, put the content category in the resource ID, for example
`products_845` or `profile_29`:

```text
POST /api/images/4bd40b2da5ca4e3b91b76308e8d1d621/products_845/1
POST /api/images/4bd40b2da5ca4e3b91b76308e8d1d621/profile_29/1
```

Alternatively, use a separate namespace for each tenant and category:

```text
tenant_id | category       | namespace
42        | products       | t42-products
42        | user profiles  | t42-profiles
43        | products       | t43-products

POST /api/images/t42-products/845/1
POST /api/images/t42-profiles/29/1
```

These example names fit the limit. A full UUID already uses all 32 characters,
so do not append a category suffix to it or truncate it to make room. For
separate namespaces, keep a stable mapping in the ERP database from
`(tenant_id, category)` to a unique namespace; a generated short identifier is
also suitable. Avoid customer names, email addresses, or other personal
information in namespaces. Different tenants should never share a namespace
unless the ERP intentionally shares their data.

Separate category namespaces can receive different image processing profiles
and can be queried separately. A tenant-wide usage total across multiple
namespaces must currently be aggregated by the ERP, because usage queries filter
one exact namespace at a time. A single tenant namespace makes those aggregate
queries simpler. A tenant namespace can also be reused by future processors so
images, video, and XML can share the tenant identifier while using separate
content APIs.

## Usage and view-count queries

The backend can query image storage usage and view counts for a tenant's
namespace. For the separate-category scheme, query each namespace assigned to
the tenant and sum results when a tenant-wide total is needed:

```text
GET /api/storage/usage?namespace=t42-products
GET /api/storage/usage?namespace=t42-profiles
GET /api/storage/views?processor=image&namespace=t42-products
GET /api/storage/views?processor=image&namespace=t42-profiles&resource_id=29&slot=1
```

For the single-namespace scheme, use the compact UUID namespace instead and
include category prefixes in resource IDs where useful, such as
`resource_id=products_845` or `resource_id=profile_29`.

The shared view-count API can accept other processor identifiers, for example
`processor=video` or `processor=xml`. Those are extension points: image is the
only processor that currently emits view events. Storage usage and view counts
are reports, not tenant quotas or atomic reservations. The ERP must apply its
own subscription limits and account for concurrent uploads.

## Security requirements and limits

The current service uses an instance-wide API key. It does not bind a key to a
tenant or restrict it to one namespace. A caller with that key can access any
namespace allowed by the instance's read/write policies. Namespace profiles
change image-processing limits only; they do not grant or restrict access.

For an ERP with multiple tenants:

1. Authenticate and authorize the user in the ERP first.
2. Resolve the tenant from the authenticated server-side identity.
3. Select and derive one of that tenant's assigned namespaces on the ERP
   backend; do not trust a namespace supplied directly by a browser or other
   untrusted client.
4. Call File Infrastructure from the ERP backend and keep `IMAGE_API_KEY` there. Do
   not send the service API key to browsers or tenant applications.
5. Apply tenant quotas and expose usage reports through the ERP's own
   authorization checks.

This arrangement gives the application a convenient logical partition, but
it does not protect tenants from a compromised ERP backend, a leaked shared
service key, or an authorization bug in the ERP. If tenants require independent
service-enforced credentials, policies, or failure boundaries, deploy separate
instances or add tenant-scoped authentication and authorization to the service.
Separate instances remain the recommended boundary for mutually distrustful
customers.
