import { records } from '../contract/records';
import { on } from '../support/brokers';

on('postgres', records);
