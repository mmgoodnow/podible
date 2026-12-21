import { familyIdentity, type FamilyIdentity } from "@podible/application/formats";
import { familyById, linkedFamilies } from "../../media/formats";
import { requireCatalogHost } from "../family-host";
import type { RpcServices } from "./binding";

type Product = FamilyIdentity<"book" | "movie" | "tv">["adapter"];

function matches<A extends Product>(identity: FamilyIdentity, product: A): identity is FamilyIdentity<A> {
  return identity.adapter === product && identity.family === product;
}

// The route fixes the product; its authority still comes from this host.
export function viewerIdentity<A extends Product>(host: RpcServices["itemServices"], product: A) {
  requireCatalogHost(host);
  const identity = familyIdentity(familyById(product, host?.registrations ?? linkedFamilies.descriptors));
  if (!matches(identity, product)) throw Error("Mismatched library registration");
  return identity;
}
