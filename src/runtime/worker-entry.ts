import { bootBackgroundWorker } from "./worker-bootstrap";
import { linkedFamilies } from "../media/formats";

await bootBackgroundWorker({families:linkedFamilies});
