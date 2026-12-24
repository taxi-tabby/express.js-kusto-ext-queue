import { canvas } from '../contract/canvas';
import { on } from '../support/brokers';

on('postgres', canvas);
